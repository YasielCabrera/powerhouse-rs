//! The server of one object.
use crate::{
    alarm::{Armed, Timer},
    bodies, exchange,
    files::{Bucket, Files, Segments, Uploads},
    log, models, objects, packages,
    rest::{Rest, Vitals, limit_notice},
    restore,
    sockets::Sockets,
    work::{Work, was_cut},
};
use anyhow::{Context, Result, anyhow, ensure};
use axum::{
    Router,
    body::Body,
    http::{HeaderValue, StatusCode, header},
    response::{IntoResponse, Response},
};
use futures::{FutureExt, StreamExt, future::join_all};
use js_sys::{Array, Function, Reflect};
use ph_api::Large;
use ph_api::socket::{ByHost, Connection, Events};
use ph_attachments::{Order, Report, Service};
use ph_extensions::{Output, isolate::Companion};
use ph_packages::ModelCompanion;
use ph_rt::{
    duty::{Budget, Changes, Duty, Next},
    time::Instant,
};
use ph_runtime::{AppKey, KEY_ENV as KEY, NEXT_KEY_ENV, Runtime, SigningKeys};
use ph_sdk::reactor::{Ending, Restarts};
use ph_store::{StoreError, embedded::EmbeddedStore};
use ph_store_object::{DurableObjectStorage, ObjectDatabase};
use ph_switchboard::{
    Config, Databases, Embedded, Missing, Parts, Published, Reports, Route, Services, Site,
    Variables, archive::Platform,
};
use ph_wire::{redact, redact_entry};
use send_wrapper::SendWrapper;
use std::{
    cell::{Cell, RefCell},
    collections::BTreeSet,
    sync::{Arc, Mutex, PoisonError},
    time::Duration,
};
use tokio::sync::oneshot;
use tower::ServiceExt;
use wasm_bindgen::prelude::*;
use wasm_bindgen_futures::JsFuture;

/// The names of the bindings, for messages.
const ACCOUNT: &str = "PH_ACCOUNT_CREDENTIAL";
/// The Worker in front gets the ticket of an event stream in this header, and
/// sends it back to open the socket for it. It removes the header of a caller.
const STREAM: &str = "ph-stream";
/// The Worker in front asks for an order about a file in this header, and gets
/// the order in it. It removes the header of a caller too.
const FILE: &str = "ph-file";
/// Bytes of a removed file stay for this time, because the platform can take
/// the database back to any moment of the last 30 days.
const KEPT_DAYS: u32 = 35;
/// Nobody can remove a document from this recovery of the platform.
const RECOVERY: Duration = Duration::from_secs(30 * 24 * 60 * 60);
/// The longest step of a workflow. An alarm keeps the object awake for it, and
/// the platform can end the object at any time.
const STEP: Duration = Duration::from_secs(10 * 60);

#[wasm_bindgen]
extern "C" {
    /// The object around the program, which lives longer than it.
    pub type Host;
    /// End the object, because of this error.
    #[wasm_bindgen(method)]
    fn abort(this: &Host, reason: &str);
    /// End the object without a fault.
    #[wasm_bindgen(method)]
    pub fn restart(this: &Host);
    /// Remember which work runs now, until the next start.
    #[wasm_bindgen(method)]
    fn runs(this: &Host, work: Option<&str>);
    /// Call [`Server::work`] soon. The caller does not wait for it.
    #[wasm_bindgen(method)]
    fn wake(this: &Host);
    /// Start the object again as soon as no call needs it.
    #[wasm_bindgen(method)]
    fn renew(this: &Host);
    /// Runs the models in JavaScript.
    #[wasm_bindgen(method, getter)]
    pub fn quickjs(this: &Host) -> models::Engines;
    /// The packages of the deployment, with their files.
    #[wasm_bindgen(method, getter)]
    pub fn packages(this: &Host) -> Vec<models::Files>;
    /// Loads the isolates for the code of packages. Without it, a package has
    /// only its models.
    #[wasm_bindgen(method, getter)]
    fn isolates(this: &Host) -> Option<packages::Loader>;
    /// Starts processes of Node for the code of packages, if the deployment has
    /// a companion.
    #[wasm_bindgen(method, getter)]
    fn companion(this: &Host) -> Option<packages::Loader>;
    /// Whether the main module of the deployment exports the class `Tables`.
    #[wasm_bindgen(method, getter)]
    fn tables(this: &Host) -> bool;
    /// The name of the object, which no other one has.
    #[wasm_bindgen(method, getter)]
    fn name(this: &Host) -> String;
    /// When the alarm of the object comes.
    #[wasm_bindgen(method, getter)]
    fn alarm(this: &Host) -> Option<f64>;
    /// Why the last program of the object ended itself with `abort`. Nobody
    /// knows it after a kill, a move or a new version. Then it must be absent,
    /// because the work of that program was not the reason.
    #[wasm_bindgen(method, getter)]
    fn crash(this: &Host) -> Option<String>;
    /// The work that ran at that moment.
    #[wasm_bindgen(method, getter)]
    fn work(this: &Host) -> Option<String>;
    /// Whether the last program ended itself only to give its memory back.
    #[wasm_bindgen(method, getter)]
    fn renewed(this: &Host) -> bool;
    /// The files of the object, if the deployment has a bucket.
    #[wasm_bindgen(method, getter)]
    pub fn files(this: &Host) -> Option<Files>;
    /// The files of uploaded packages, in the same bucket.
    #[wasm_bindgen(method, getter)]
    fn uploads(this: &Host) -> Option<Files>;
    /// The old operations of this object, in the same bucket.
    #[wasm_bindgen(method, getter)]
    fn segments(this: &Host) -> Option<Files>;
    /// What `ph-rs cloud` wrote about the Connect site, if the settings name
    /// one and the static files of the deployment have it.
    #[wasm_bindgen(method, getter)]
    fn site(this: &Host) -> Option<String>;
    /// The number of this object among those that are one server.
    #[wasm_bindgen(method, getter)]
    pub fn object(this: &Host) -> usize;
    /// How many objects are this server.
    #[wasm_bindgen(method, getter)]
    pub fn objects(this: &Host) -> usize;
    /// The files of another one, if the deployment has a bucket.
    #[wasm_bindgen(method)]
    pub fn folder(this: &Host, object: usize) -> Option<Files>;
    /// Call [`Server::answer`] of another one.
    #[wasm_bindgen(method, catch)]
    pub async fn ask(this: &Host, object: usize, question: &str) -> Result<JsValue, JsValue>;
    /// Give another one the request of a client. `headers` has pairs.
    #[wasm_bindgen(method, catch)]
    pub async fn send(
        this: &Host,
        object: usize,
        url: &str,
        headers: &Array,
        body: js_sys::Uint8Array,
    ) -> Result<JsValue, JsValue>;
    /// The sockets that are open at the start, as pairs of a name and a socket.
    #[wasm_bindgen(method, getter)]
    pub fn sockets(this: &Host) -> Array;
    /// Make a pair of sockets. The platform holds the second one under this
    /// name while the object sleeps.
    #[wasm_bindgen(method)]
    pub fn accept(this: &Host, name: &str) -> Array;
}

/// A Switchboard on the storage of one Durable Object.
#[wasm_bindgen]
pub struct Server {
    store: Arc<EmbeddedStore<Armed>>,
    timer: Arc<Timer>,
    runtime: Runtime,
    router: Router,
    services: Arc<Embedded>,
    sockets: Arc<Sockets>,
    /// Absent while a call of [`Server::work`] has it.
    work: RefCell<Option<Work>>,
    /// Something happened since the last round of the work began.
    more: Cell<bool>,
    /// The bodies that are open while their query or mutation runs.
    bodies: RefCell<Vec<oneshot::Receiver<()>>>,
    /// The duties of this crate and of the tests.
    extra: Extra,
    news: Changes,
    rest: Rest,
    /// What [`Server::configuration`] gives.
    page: Option<String>,
}
type Extra = Arc<Mutex<Vec<Arc<dyn Duty>>>>;

#[wasm_bindgen]
impl Server {
    /// Open the store and start all services. `settings` is the JSON of the
    /// settings of a server, and `bindings` has the secrets by their names. If
    /// the deployment did not give something, the error has its names in
    /// `missing`. If an archive has to fill the store first, the error has
    /// `unfinished`, and [`crate::Restore`] takes the archive.
    ///
    /// A panic leaves the module in an unknown state, and every request that
    /// waits would wait forever. So it calls `abort` of the host, which has to
    /// end the object.
    pub async fn open(
        storage: DurableObjectStorage,
        settings: String,
        bindings: JsValue,
        host: Host,
    ) -> Result<Server, JsValue> {
        let host = watched(host);
        // This future is too large for the stack of the caller.
        let bindings = SendWrapper::new(bindings);
        let server = Box::pin(open(storage, &settings, bindings, host));
        server.await.map_err(thrown)
    }

    /// Answer one request.
    pub async fn fetch(&self, request: web_sys::Request) -> Result<web_sys::Response, JsValue> {
        if let Some(ticket) = request.headers().get(STREAM)? {
            let client = self.sockets.begin(&ticket);
            return match client.map_err(|e| JsError::new(&format!("{e:#}")))? {
                Some((client, holds)) => {
                    let mut answer = StatusCode::SWITCHING_PROTOCOLS.into_response();
                    if holds {
                        let holds = HeaderValue::from_static("holds");
                        answer.headers_mut().insert(STREAM, holds);
                    }
                    exchange::upgraded(answer, &client)
                }
                None => exchange::outgoing(StatusCode::NOT_FOUND.into_response()).await,
            };
        }
        let (method, began) = (request.method(), Instant::now());
        // The Worker in front logs the request if it moves the bytes of a file.
        let mut in_front = false;
        let mut answer = match exchange::incoming(&request) {
            Ok(mut request) => {
                request.extensions_mut().insert(ByHost);
                if let Some(report) = request.headers_mut().remove(FILE) {
                    let report = serde_json::from_slice::<Report>(report.as_bytes());
                    let report = report.map_err(|e| JsError::new(&e.to_string()))?;
                    in_front = !matches!(report, Report::Ask { .. });
                    request.extensions_mut().insert(report);
                }
                let mut answer = match self.router.clone().oneshot(request).await {
                    Ok(answer) => answer,
                    Err(never) => match never {},
                };
                // The Worker in front obeys these two, so no route may set them.
                let order = answer.extensions_mut().remove::<Order>();
                let headers = answer.headers_mut();
                headers.remove(STREAM);
                headers.remove(FILE);
                in_front |= order.is_some();
                if let Some(order) = order {
                    let order = serde_json::to_string(&order).unwrap_or_default();
                    let order = HeaderValue::from_str(&order);
                    headers.insert(FILE, order.map_err(|e| JsError::new(&e.to_string()))?);
                }
                answer
            }
            Err(status) => status.into_response(),
        };
        let route = answer.extensions().get::<Route>().cloned();
        // It has the status that the client gets.
        let tell = |status| {
            if !in_front {
                tell(&method, route.as_ref(), status, began);
            }
        };
        if !lasts(&answer) {
            tell(answer.status());
            return exchange::outgoing(answer).await;
        }
        // The same rule as for the connections of the native server.
        let Some(place) = self.sockets.place() else {
            let refused = ph_api::failure(
                StatusCode::SERVICE_UNAVAILABLE,
                "TOO_MANY_STREAMS",
                "The server has no place for another event stream or WebSocket.",
            );
            tell(refused.status());
            return exchange::outgoing(refused).await;
        };
        if let Some(connection) = answer.extensions_mut().remove::<Connection>() {
            tell(answer.status());
            let client = self.sockets.connect(connection, place);
            return exchange::upgraded(answer, &client);
        }
        let answer = match answer.extensions_mut().remove::<Events>() {
            Some(events) => match self.sockets.ticket(events, place) {
                Some(ticket) => {
                    let ticket = HeaderValue::from_str(&ticket);
                    let ticket = ticket.map_err(|e| JsError::new(&e.to_string()))?;
                    answer.headers_mut().insert(STREAM, ticket);
                    answer
                }
                None => ph_api::failure(
                    StatusCode::PAYLOAD_TOO_LARGE,
                    "PAYLOAD_TOO_LARGE",
                    "A subscription can have 512 KiB.",
                ),
            },
            // A query or a mutation, which keeps the object awake.
            None => {
                let (open, end) = oneshot::channel::<()>();
                self.bodies.borrow_mut().push(end);
                answer.map(|body| {
                    Body::from_stream(body.into_data_stream().inspect(move |_| {
                        let _held = (&place, &open);
                    }))
                })
            }
        };
        tell(answer.status());
        exchange::outgoing(answer).await
    }

    /// Answer another object of this server, or the Worker in front, which asks
    /// where a drive is.
    pub async fn answer(&self, question: String) -> Result<String, JsError> {
        let answer = self.services.answer_object(&question).await;
        answer.map_err(|e| JsError::new(&redact(&format!("{e:#}"))))
    }

    /// A client sent this message over the socket with this name. The platform
    /// must not end the program before the end of this call.
    pub async fn message(&self, name: String, message: JsValue) {
        self.sockets.receive(&name, message).await;
    }
    /// The socket with this name is closed.
    pub fn closed(&self, name: &str) {
        self.sockets.closed(name);
    }

    /// Do the work that is due and that no request asks for, up to a limit, and
    /// set the alarm for the rest. Call this after each request. If a call is
    /// running, it goes on for this one, and this one ends at once. An event
    /// stream can run a mutation after its request ended, so then this waits.
    pub async fn work(&self) {
        self.rounds().await;
        let bodies = self.bodies.take();
        if !bodies.is_empty() {
            join_all(bodies).await;
            self.rounds().await;
        }
    }
    /// Write the counters now, and do not wait for a quiet moment.
    pub fn hurry(&self) {
        self.rest.hurry();
    }
    /// Whether nothing runs or waits that the end of the program would cut off,
    /// apart from the calls of the platform and its sockets.
    pub fn idle(&self) -> bool {
        let rests = self.work.borrow().as_ref().is_some_and(Work::rests);
        let busy = self.runtime.reactor().is_busy();
        let used = !self.bodies.borrow().is_empty() || self.sockets.waits();
        rests && !busy && !used && !self.rest.waits()
    }
    /// Keep the counters, and send the metrics, traces and error reports. Call
    /// this after each `work`, and do not wait for it. It ends soon after the
    /// last piece of work, and the object can sleep.
    pub async fn rest(&self) {
        self.rest.begin().await;
    }
    async fn rounds(&self) {
        self.more.set(true);
        let Some(mut work) = self.work.take() else {
            return;
        };
        let reactor = self.runtime.reactor();
        while self.more.replace(false) {
            let next = work.settle(|| reactor.is_busy()).await;
            self.timer.rest(next);
        }
        self.work.replace(Some(work));
    }

    /// Do the same when the alarm of the object comes. `planned` is its time, if
    /// the platform tells it.
    pub async fn alarm(&self, planned: Option<f64>) -> Result<(), JsError> {
        self.timer.came(planned);
        let work = self.work.take();
        if let Some(mut work) = work {
            // Without this note the work would still run.
            if let Err(error) = work.begin_alarm().await {
                tracing::warn!("the start of the alarm is not stored: {error:#}");
            }
            self.work.replace(Some(work));
        }
        // The next alarm must be safe before anything can end the program.
        let safe = self.timer.flush().await;
        safe.map_err(|e| JsError::new(&format!("{e:#}")))?;
        self.rounds().await;
        Ok(())
    }

    /// What the server used since its start, as JSON: the bytes of memory, and
    /// the rows that the database read and wrote. Each change of the alarm is
    /// one more written row.
    pub fn usage(&self) -> String {
        let rows = self.store.sql().database.rows();
        let memory = core::arch::wasm32::memory_size(0) * 64 * 1024;
        serde_json::json!({
            "memory": memory,
            "read": rows.read,
            "written": rows.written,
            "alarms": self.timer.orders(),
            "sockets": self.sockets.count(),
        })
        .to_string()
    }

    /// The public configuration of the Connect site with the ids of its drives,
    /// as JSON. `page` has `text`, `mime` and `etag`, and `settings` names the
    /// settings of the site. Everybody may read it.
    pub fn configuration(&self) -> Option<String> {
        self.page.clone()
    }

    /// Why the code of a package may not send a request to this URL, or nothing.
    /// `network` comes from its isolate.
    pub fn refusal(&self, url: &str, network: Option<String>) -> Option<String> {
        packages::refusal(url, network.as_deref())
    }

    /// Run a file of model cases against the models of this server.
    #[cfg(feature = "examples")]
    pub async fn cases(&self, suite: Vec<u8>) -> Result<String, JsError> {
        let models = self.runtime.reactor().registry();
        let work = || ph_model::cases::verify(&models, &suite);
        let result = ph_model::run::Run::complete(work).await?;
        Ok(result.to_string())
    }

    /// End the object as an error in the program does. The tests call it. No
    /// request can.
    pub fn panic(&self) {
        panic!("a test ends this object");
    }

    /// Forget what is known about the credentials of an account. The tests call
    /// it. No request can.
    pub async fn invalidate(&self, address: String) -> Result<(), JsError> {
        let done = self
            .sockets
            .api
            .host
            .invalidate_credential(&address, None, None);
        done.await
            .map(drop)
            .map_err(|e| JsError::new(&format!("{e:#}")))
    }

    /// Add a duty of a test. `pass` answers with the milliseconds until it is
    /// due again, or with nothing if it waits for a commit.
    pub fn duty(&self, name: String, pass: Function) {
        let pass = SendWrapper::new(pass);
        let mut extra = self.extra.lock().unwrap_or_else(PoisonError::into_inner);
        extra.push(Arc::new(Given { name, pass }));
        self.news.tell();
    }
}
/// One line for each request. The path can be the secret of a webhook, so the
/// line has only the pattern of the route.
pub(crate) fn tell(method: &str, route: Option<&Route>, status: StatusCode, began: Instant) {
    let route = route.map_or("(no route)", Route::pattern);
    let status = status.as_u16();
    let ms = began.elapsed().as_millis() as u64;
    tracing::info!(target: "ph_worker::request", method, route, status, ms, "{method} {route} {status}");
}
/// The place of the attachments in the bucket.
pub(crate) fn files_of(host: &Host) -> Option<String> {
    host.files().map(|_| format!("files/{}/", host.name()))
}
/// The host, which learns about each panic.
pub(crate) fn watched(host: Host) -> Arc<SendWrapper<Host>> {
    let host = Arc::new(SendWrapper::new(host));
    let watcher = host.clone();
    std::panic::set_hook(Box::new(move |info| {
        watcher.abort(&redact(&info.to_string()))
    }));
    log::start();
    host
}
/// The error for the log. The name of a setting is no secret, and the operator
/// needs it.
fn public(error: &anyhow::Error) -> String {
    const UNKNOWN: &str = "unknown field ";
    let text = format!("{error:#}");
    let name = text.split(UNKNOWN).nth(1).and_then(|t| t.split('`').nth(1));
    let clean = redact_entry(&text);
    match name {
        Some(name) => clean.replacen(&format!("{UNKNOWN}…"), &format!("{UNKNOWN}`{name}`"), 1),
        None => clean,
    }
}
/// Why the object did not start.
pub(crate) fn thrown(e: anyhow::Error) -> JsValue {
    let error = js_sys::Error::new(&public(&e));
    // These fail only for an object that is frozen.
    if let Some(Missing(names)) = e.downcast_ref() {
        let names = names.iter().map(|&name| JsValue::from(name));
        let names = names.collect::<Array>();
        let _ = Reflect::set(&error, &"missing".into(), &names);
    }
    if let Some(StoreError::Unfinished) = e.downcast_ref() {
        let _ = Reflect::set(&error, &"unfinished".into(), &true.into());
    }
    error.into()
}
/// Whether the answer goes on for as long as the client likes.
fn lasts(answer: &Response) -> bool {
    let kind = answer.headers().get(header::CONTENT_TYPE);
    answer.status() == StatusCode::SWITCHING_PROTOCOLS
        || kind.is_some_and(|kind| kind.as_bytes().starts_with(b"text/event-stream"))
}

/// A duty in JavaScript.
struct Given {
    name: String,
    pass: SendWrapper<Function>,
}
#[ph_rt::async_trait]
impl Duty for Given {
    fn name(&self) -> &str {
        &self.name
    }
    async fn pass(&self, budget: &Budget) -> Result<Next> {
        budget.item();
        let failed = |e: JsValue| anyhow!("{e:?}");
        let pass = self.pass.call0(&JsValue::NULL).map_err(failed)?;
        let pass = SendWrapper::new(JsFuture::from(js_sys::Promise::resolve(&pass)));
        let pause = pass.await.map_err(failed)?.as_f64();
        Ok(pause.map_or(Next::Change(None), |pause| {
            Next::after(Duration::from_millis(pause as u64))
        }))
    }
}

/// What the reactor has to know about the object.
struct Object {
    host: Arc<SendWrapper<Host>>,
    last: Ending,
    timer: Arc<Timer>,
}
#[async_trait::async_trait]
impl Restarts for Object {
    fn last(&self) -> Ending {
        self.last.clone()
    }
    async fn flush(&self) -> Result<()> {
        self.timer.flush().await
    }
    fn runs(&self, work: Option<&str>) {
        self.host.runs(work);
    }
}

/// Gives a secret by its name.
type Secrets = Box<dyn Fn(&str) -> Option<String> + Send + Sync>;
/// What the deployment gives to a server.
pub(crate) struct Deployment {
    /// The current one, and the next one during a change.
    pub keys: (Option<AppKey>, Option<AppKey>),
    pub account: Option<serde_json::Value>,
    pub config: Config,
    pub read: Secrets,
    pub databases: Databases,
}
/// Whether the binding `name` can be the database for the tables of packages.
fn database(bindings: &JsValue, name: &str) -> Result<(), String> {
    let binding = Reflect::get(bindings, &name.into()).unwrap_or_default();
    // Hyperdrive gives an object.
    let address = Reflect::get(&binding, &"connectionString".into()).ok();
    let address = binding.as_string().or(address.and_then(|a| a.as_string()));
    match address {
        Some(url) if url.starts_with("postgres") => Ok(()),
        Some(_) => Err(format!(
            "The binding {name} for the tables of packages has no URL of PostgreSQL"
        )),
        None => Err(format!(
            "The deployment has no binding {name}, which the settings name as the database for the tables of packages. Make it a Hyperdrive configuration or a secret with the URL, as docs/worker.md describes"
        )),
    }
}
pub(crate) fn deployment(settings: &str, bindings: SendWrapper<JsValue>) -> Result<Deployment> {
    let companion = Reflect::get(&bindings, &COMPANION.into());
    let lacks_companion = companion.is_ok_and(|binding| binding.is_undefined());
    let of = bindings.clone();
    let databases: Databases = Arc::new(move |name| database(&of, name));
    let read = move |name: &str| Reflect::get(&bindings, &name.into()).ok()?.as_string();
    // A secret can also be a text that is not a key, for example the answer to
    // a question of a template.
    let key = |name| read(name).and_then(|key| AppKey::from_key_pair(&key).ok());
    let keys = (key(KEY), key(NEXT_KEY_ENV));
    if keys.1.is_none() && read(NEXT_KEY_ENV).is_some_and(|text| !text.is_empty()) {
        tracing::warn!("{NEXT_KEY_ENV} is not a key, so the server ignores it");
    }
    let text = settings;
    let (settings, mut missing) = match Config::for_worker(text, &read) {
        Ok(settings) => (Some(settings), Missing::default()),
        Err(error) => (None, error.downcast().context("PH_CONFIG is not valid")?),
    };
    if let (None, None) = keys {
        missing.0.insert(0, KEY);
    }
    let Some(settings) = settings.filter(|_| missing.0.is_empty()) else {
        // A complete server also starts without it, and says so at /ready.
        let text: serde_json::Value = serde_json::from_str(text).unwrap_or_default();
        let wanted = &text["extensions"]["companion"];
        if lacks_companion && (*wanted == true || wanted.is_string()) {
            missing.0.push(COMPANION);
        }
        return Err(missing.into());
    };
    for warning in settings.warnings {
        tracing::warn!("{warning}");
    }
    let config = settings.config;
    let account = read(ACCOUNT).filter(|text| !text.is_empty());
    // The error would quote the value.
    let account = account
        .map(|text| serde_json::from_str(&text).ok())
        .map(|account| account.with_context(|| format!("{ACCOUNT} is not a credential in JSON")))
        .transpose()?;
    Ok(Deployment {
        keys,
        account,
        config,
        read: Box::new(read),
        databases,
    })
}

/// The Connect site of the settings. Its files are outside of the server, so
/// somebody could deploy the ones of other settings.
fn site(config: &Config, published: Option<String>) -> Result<Option<Published>> {
    const AGAIN: &str = "`ph-rs cloud deploy` and `ph-rs cloud site` make them";
    let Some(connect) = config.server.site() else {
        return Ok(None);
    };
    let published = published.with_context(|| {
        format!("the deployment does not have the files of the site in server.connect. {AGAIN}")
    })?;
    let site: Published = serde_json::from_str(&published)?;
    ensure!(
        site.settings == connect.digest()?,
        "the files of the site belong to other settings than server.connect. {AGAIN}"
    );
    Ok(Some(site))
}

async fn open(
    storage: DurableObjectStorage,
    settings: &str,
    bindings: SendWrapper<JsValue>,
    host: Arc<SendWrapper<Host>>,
) -> Result<Server> {
    let Deployment {
        keys: (current, next),
        account,
        mut config,
        read,
        databases,
    } = deployment(settings, bindings)?;
    let site = site(&config, host.site())?;
    config.server.connect = None;
    config.for_object(host.object(), host.objects())?;
    let timer = Timer::new(&storage, host.alarm());
    let mut store = EmbeddedStore::open(Armed {
        database: ObjectDatabase::new(storage),
        timer: timer.clone(),
    })?;
    match host.segments() {
        Some(files) => store = store.with_files(Arc::new(Segments::new(files))),
        None if store.has_segments() => tracing::error!(
            "old operations of this server are in an R2 bucket, and the deployment has none with the binding PH_ATTACHMENTS: a request that needs them fails until it has"
        ),
        None => {}
    }
    let store = Arc::new(store);
    let SigningKeys { key, other } = SigningKeys::choose(store.as_ref(), current, next).await?;
    let objects = objects::join(&host, store.as_ref()).await?;
    let vitals = Arc::new(Vitals::open(store.clone(), timer.clone(), host.renewed())?);
    let numbers = vitals.clone();
    let reports = Reports::open(&config, move || numbers.numbers())?;
    reports.restore(vitals.totals());
    let last = match host.crash() {
        Some(reason) => {
            // The next panic can come before the first rest of this program.
            vitals.begin();
            reports.panicked(&reason);
            reports.send_events().await;
            Ending::Crash {
                reason,
                work: host.work(),
            }
        }
        None if was_cut(store.as_ref()).await? => {
            vitals.begin();
            Ending::Cut
        }
        None => Ending::Quiet,
    };
    let node = config.node.clone();
    let others = host.object() != ph_api::HOME;
    let mut models = models::of(host.quickjs(), host.packages());
    models.files = host
        .uploads()
        .map(|files| Arc::new(Uploads::new(files, others)) as _);
    models.companion = config.extensions.companion.on();
    let companion = packages::companion(models.companion, host.companion(), &host.name());
    let node_models = packages::models(&companion, store.clone(), OUTPUT);
    models.loader.companion = match (&companion, &node_models) {
        (Companion::Off, _) => ModelCompanion::Off,
        (_, Some(models)) => ModelCompanion::On(models.clone()),
        (_, None) => ModelCompanion::Missing,
    };
    let mut parts =
        ph_runtime::Parts::with_models(store.clone(), key, account, models, node).await?;
    parts.reactor.access_cache = Some(ACCESS);
    parts.reactor.page_weight = Some(PAGE);
    parts.reactor.observer = Some(reports.observer());
    let slept = last == Ending::Quiet;
    parts.restarts = Some(Arc::new(Object {
        host: host.clone(),
        last,
        timer: timer.clone(),
    }));
    let runtime = Runtime::assemble(parts).await?;
    let _ = vitals.reactor.set(runtime.reactor().clone());
    let files = host.files();
    if files.is_none() && config.attachments.enabled {
        tracing::warn!(
            "the deployment has no R2 bucket with the binding PH_ATTACHMENTS, so this server has no attachments, and nobody can upload a package"
        );
    }
    let lacks_administrator = config.lacks_administrator();
    let lacks_companion = matches!(companion, Companion::Missing);
    if lacks_companion {
        tracing::warn!("{NO_COMPANION}");
    }
    let mut parts = Parts::new(config, &runtime);
    parts.variables = Variables::new(move |name| read(name).map(Into::into));
    parts.attachments = files.map(|files| {
        let files = Arc::new(Bucket::new(files));
        let mut service = Service::over(runtime.reactor().clone(), files);
        service.kept_days = KEPT_DAYS;
        service.follow_erasures();
        service
    });
    parts.objects = objects;
    parts.site = site.filter(|_| !others).map(Site::Published);
    parts.step_limit = Some(STEP);
    parts.recovery = Some(RECOVERY);
    parts.output = OUTPUT;
    parts.other_key = other;
    parts.reports = Some(reports.clone());
    if let Some(notice) = limit_notice(&store) {
        tracing::warn!("{notice}");
    }
    let exported = host.tables();
    let databases: Databases = Arc::new(move |name| match exported {
        _ if others => Err(NO_TABLES_HERE.into()),
        true => databases(name),
        false => Err(NO_TABLES.into()),
    });
    let named = parts.config.database_bindings().into_iter();
    let lacks_tables: BTreeSet<_> = named.filter_map(|name| databases(name).err()).collect();
    for problem in &lacks_tables {
        tracing::warn!("{problem}");
    }
    parts.databases = Some(databases);
    let full = store.clone();
    parts.notice = Some(Arc::new(move || {
        let companion = lacks_companion.then(|| NO_COMPANION.to_owned());
        let lines = limit_notice(&full).into_iter().chain(companion);
        let lines: Vec<_> = lines.chain(lacks_tables.iter().cloned()).collect();
        let notice = (!lines.is_empty()).then(|| lines.join("\n"));
        std::future::ready(notice).boxed()
    }));
    parts.platform = Some(Platform {
        give_up: restore::give_up(store.clone(), timer.clone(), host.clone()),
        files: files_of(&host),
    });
    let waits = host.clone();
    parts.wake = Some(Arc::new(move || waits.wake()));
    let again = host.clone();
    parts.renew = Some(Arc::new(move || again.renew()));
    parts.large = Some(Large::new(Arc::new(bodies::Table::open(store.clone())?)));
    let isolates = host.isolates();
    let isolates =
        isolates.map(|loader| packages::host(loader, companion, host.name(), store.clone()));
    parts.packages = isolates.clone().map(|isolates| isolates as _);
    let services = Arc::new(Services::build(parts).await?);
    if lacks_administrator {
        let found = services.api.host.stored_administrator(OWNERLESS).await?;
        ensure!(
            found != Some(false),
            "nobody can be an administrator of this server. Name the accounts in authorization.admins of PH_CONFIG, or set node.renown so that accounts can sign in"
        );
        if found.is_none() {
            tracing::warn!(
                "the first {OWNERLESS} documents with permissions have no owner and no administrator, so perhaps nobody can administer this server"
            );
        }
    }
    let sockets = Sockets::open(services.api.clone(), host, store.clone(), slept).await?;
    let extra = Extra::default();
    extra
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .push(sockets.clone());
    // While an object starts, no isolate would get an answer from it.
    if let Some(isolates) = isolates {
        isolates.begin();
    }
    if let Some(models) = node_models {
        models.begin();
    }
    Ok(Server {
        store,
        timer,
        router: services.router(),
        page: services.site.as_ref().and_then(|site| {
            let page = site.configuration()?;
            Some(serde_json::json!({"settings": site.settings, "page": page}).to_string())
        }),
        sockets,
        news: services.news(),
        work: RefCell::new(Some(work(&runtime, services.clone(), extra.clone()).await?)),
        extra,
        services,
        more: Cell::new(false),
        bodies: RefCell::default(),
        rest: Rest::new(reports, vitals),
        runtime,
    })
}
/// The binding of the processes for Node.
const COMPANION: &str = "COMPANION";
const NO_COMPANION: &str = "extensions.companion is on, but the deployment has no binding COMPANION for the class Companion, or for a service with the secret PH_COMPANION_TOKEN, so code of packages that needs Node does not start";
/// The place of a processor in the feed belongs to its tables, and each object
/// has another feed.
const NO_TABLES_HERE: &str = "Tables of packages are only for the documents of the first object. In the others, code that needs them does not start";
const NO_TABLES: &str = "The main module of the deployment does not export the class Tables, so packages have no tables. Add it to the exports of worker.js, as docs/worker.md describes";
/// What a package prints can have a secret, and everybody with access to the
/// platform reads the log. The tests need it.
const OUTPUT: Output = match cfg!(feature = "examples") {
    true => Output::Log,
    false => Output::Reasons,
};
/// How many documents keep their parents and permissions in memory, in each of
/// three caches. A document with one owner needs less than one kilobyte.
const ACCESS: usize = 4096;
/// What the documents or operations of one page can weigh, as much as the largest
/// state of one document.
const PAGE: usize = 4 * 1024 * 1024;
/// So many documents without an administrator are read to find one that has it.
const OWNERLESS: usize = 1000;

/// The background work of both. It keeps the services as long as the object
/// lives, because the platform ends an object without a word.
async fn work(runtime: &Runtime, services: Arc<Embedded>, extra: Extra) -> Result<Work> {
    let (news, own) = (services.news(), runtime.duties());
    let all = move || {
        let extra = extra.lock().unwrap_or_else(PoisonError::into_inner);
        let given = own.iter().chain(extra.iter()).cloned();
        given.chain(services.duties()).collect()
    };
    Work::open(all, &news, runtime.reactor().clone()).await
}
