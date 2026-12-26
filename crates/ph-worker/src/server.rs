//! The server of one object.
use crate::{
    alarm::{Armed, Timer},
    exchange, log,
    work::{Work, was_cut},
};
use anyhow::{Context, Result, anyhow};
use axum::{
    Router,
    body::Body,
    extract::Request,
    http::{StatusCode, header},
    response::{IntoResponse, Response},
};
use futures::StreamExt;
use js_sys::{Function, Reflect};
use ph_rt::duty::{Budget, Changes, Duty, Next};
use ph_runtime::{AppKey, Runtime};
use ph_sdk::{
    Registry,
    reactor::{Ending, Restarts},
};
use ph_store::embedded::EmbeddedStore;
use ph_store_object::{DurableObjectStorage, ObjectDatabase};
use ph_switchboard::{Config, Embedded, Parts, Services, Variables};
use send_wrapper::SendWrapper;
use serde_json::Value;
use std::{
    cell::{Cell, RefCell},
    sync::{Arc, Mutex, PoisonError},
    time::Duration,
};
use tokio::sync::Semaphore;
use tower::ServiceExt;
use wasm_bindgen::prelude::*;
use wasm_bindgen_futures::JsFuture;

/// The names of the bindings, for messages.
const KEY: &str = "PH_RENOWN_PRIVATE_KEY";
const ACCOUNT: &str = "PH_ACCOUNT_CREDENTIAL";
/// The largest request body, if the settings have no other. An object has 128
/// MB, and a request needs several times the size of its body. So the usual
/// 50 MiB would let one request end the object.
const BODY: usize = 4 * 1024 * 1024;

#[wasm_bindgen]
extern "C" {
    /// The object around the program, which lives longer than it.
    pub type Host;
    /// End the object, because of this error.
    #[wasm_bindgen(method)]
    fn abort(this: &Host, reason: &str);
    /// Remember which work runs now, until the next start.
    #[wasm_bindgen(method)]
    fn runs(this: &Host, work: Option<&str>);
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
}

/// A Switchboard on the storage of one Durable Object.
#[wasm_bindgen]
pub struct Server {
    store: Arc<EmbeddedStore<Armed>>,
    timer: Arc<Timer>,
    runtime: Runtime,
    router: Router,
    /// One place for each event stream, because each keeps the object awake.
    streams: Arc<Semaphore>,
    /// Absent while a call of [`Server::work`] has it.
    work: RefCell<Option<Work>>,
    /// Something happened since the last round of the work began.
    more: Cell<bool>,
    /// The duties of the tests.
    extra: Extra,
    news: Changes,
}
type Extra = Arc<Mutex<Vec<Arc<dyn Duty>>>>;

#[wasm_bindgen]
impl Server {
    /// Open the store and start all services. `settings` is the JSON of the
    /// settings of a server, and `bindings` has the secrets by their names.
    ///
    /// A panic leaves the module in an unknown state, and every request that
    /// waits would wait forever. So it calls `abort` of the host, which has to
    /// end the object.
    pub async fn open(
        storage: DurableObjectStorage,
        settings: String,
        bindings: JsValue,
        host: Host,
    ) -> Result<Server, JsError> {
        let host = Arc::new(SendWrapper::new(host));
        let watcher = host.clone();
        std::panic::set_hook(Box::new(move |info| watcher.abort(&info.to_string())));
        log::start();
        // This future is too large for the stack of the caller.
        let bindings = SendWrapper::new(bindings);
        let server = Box::pin(open(storage, &settings, bindings, host));
        server.await.map_err(|e| JsError::new(&format!("{e:#}")))
    }

    /// Answer one request.
    pub async fn fetch(&self, request: web_sys::Request) -> Result<web_sys::Response, JsValue> {
        let answer = match exchange::incoming(&request) {
            Ok(request) if opens_socket(&request) => ph_api::failure(
                StatusCode::NOT_IMPLEMENTED,
                "WEBSOCKET_NOT_SUPPORTED",
                "This server cannot open a WebSocket yet. Subscribe with server-sent events at /graphql/stream, or ask again after a pause.",
            ),
            Ok(request) => self.answer(request).await,
            Err(status) => status.into_response(),
        };
        exchange::outgoing(answer).await
    }

    /// Do the work that is due and that no request asks for, up to a limit, and
    /// set the alarm for the rest. Call this after each request. If a call is
    /// running, it goes on for this one, and this one ends at once.
    pub async fn work(&self) {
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

    /// Do the same when the alarm of the object comes.
    pub async fn alarm(&self) -> Result<(), JsError> {
        self.timer.came();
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
        self.work().await;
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
        })
        .to_string()
    }

    /// End the object as an error in the program does. The tests call it. No
    /// request can.
    pub fn panic(&self) {
        panic!("a test ends this object");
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
impl Server {
    async fn answer(&self, request: Request) -> Response {
        match self.router.clone().oneshot(request).await {
            Ok(answer) => self.counted(answer),
            Err(never) => match never {},
        }
    }
    /// The same rule as for the connections of the native server.
    fn counted(&self, answer: Response) -> Response {
        let kind = answer.headers().get(header::CONTENT_TYPE);
        if !kind.is_some_and(|kind| kind.as_bytes().starts_with(b"text/event-stream")) {
            return answer;
        }
        let Ok(place) = self.streams.clone().try_acquire_owned() else {
            return ph_api::failure(
                StatusCode::SERVICE_UNAVAILABLE,
                "TOO_MANY_STREAMS",
                "The server has no place for another event stream or WebSocket.",
            );
        };
        answer.map(|body| {
            Body::from_stream(body.into_data_stream().inspect(move |_| {
                let _held = &place;
            }))
        })
    }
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

fn opens_socket(request: &Request) -> bool {
    let upgrade = request.headers().get(header::UPGRADE);
    upgrade.is_some_and(|to| to.as_bytes().eq_ignore_ascii_case(b"websocket"))
}

async fn open(
    storage: DurableObjectStorage,
    settings: &str,
    bindings: SendWrapper<JsValue>,
    host: Arc<SendWrapper<Host>>,
) -> Result<Server> {
    let read = move |name: &str| Reflect::get(&bindings, &name.into()).ok()?.as_string();
    let mut config: Config = serde_json::from_str(settings).context("PH_CONFIG is not valid")?;
    let given: Value = serde_json::from_str(settings)?;
    if given.pointer("/server/limits/maxBodyBytes").is_none() {
        config.server.limits.max_body_bytes = BODY;
    }
    // The Worker in front overwrites these headers.
    config.server.trust_forwarded_headers = true;
    let key = read(KEY).with_context(|| format!("the secret {KEY} is not set"))?;
    // The reason could show a part of the key.
    let key = AppKey::from_key_pair(&key)
        .map_err(|_| anyhow!("the secret {KEY} is not a P-256 key pair in the JWK form"))?;
    let account = read(ACCOUNT).filter(|text| !text.is_empty());
    let account = account.map(|text| serde_json::from_str(&text));
    let account = account
        .transpose()
        .with_context(|| format!("{ACCOUNT} is not valid"))?;

    let timer = Timer::new(&storage, host.alarm());
    let store = Arc::new(EmbeddedStore::open(Armed {
        database: ObjectDatabase::new(storage),
        timer: timer.clone(),
    })?);
    let last = match host.crash() {
        Some(reason) => Ending::Crash {
            reason,
            work: host.work(),
        },
        None if was_cut(store.as_ref()).await? => Ending::Cut,
        None => Ending::Quiet,
    };
    let node = config.node.clone();
    let mut parts =
        ph_runtime::Parts::in_store(store.clone(), key, account, Registry::new(), node).await?;
    parts.restarts = Some(Arc::new(Object {
        host,
        last,
        timer: timer.clone(),
    }));
    let runtime = Runtime::assemble(parts).await?;
    let streams = Arc::new(Semaphore::new(config.server.limits.max_streams()));
    let mut parts = Parts::new(config, &runtime);
    parts.variables = Variables::new(move |name| read(name).map(Into::into));
    let services = Services::build(parts).await?;
    let extra = Extra::default();
    Ok(Server {
        store,
        timer,
        router: services.router(),
        streams,
        news: services.news(),
        work: RefCell::new(Some(work(&runtime, services, extra.clone()).await?)),
        extra,
        more: Cell::new(false),
        runtime,
    })
}
/// The background work of both. It keeps the services as long as the object
/// lives, because the platform ends an object without a word.
async fn work(runtime: &Runtime, services: Embedded, extra: Extra) -> Result<Work> {
    let (news, own) = (services.news(), runtime.duties());
    let all = move || {
        let extra = extra.lock().unwrap_or_else(PoisonError::into_inner);
        let given = own.iter().chain(extra.iter()).cloned();
        given.chain(services.duties()).collect()
    };
    Work::open(all, &news, runtime.reactor().clone()).await
}
