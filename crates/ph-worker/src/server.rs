//! The server of one object.
use crate::{exchange, log, work::Work};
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
use ph_runtime::{AppKey, Runtime};
use ph_sdk::Registry;
use ph_store_object::{DurableObjectStorage, ObjectStore};
use ph_switchboard::{Config, Embedded, Parts, Services, Variables};
use send_wrapper::SendWrapper;
use serde_json::Value;
use std::{
    cell::{Cell, RefCell},
    sync::Arc,
};
use tokio::sync::Semaphore;
use tower::ServiceExt;
use wasm_bindgen::prelude::*;

/// The names of the bindings, for messages.
const KEY: &str = "PH_RENOWN_PRIVATE_KEY";
const ACCOUNT: &str = "PH_ACCOUNT_CREDENTIAL";
/// The largest request body, if the settings have no other. An object has 128
/// MB, and a request needs several times the size of its body. So the usual
/// 50 MiB would let one request end the object.
const BODY: usize = 4 * 1024 * 1024;

/// A Switchboard on the storage of one Durable Object.
#[wasm_bindgen]
pub struct Server {
    store: Arc<ObjectStore>,
    runtime: Runtime,
    router: Router,
    /// One place for each event stream, because each keeps the object awake.
    streams: Arc<Semaphore>,
    /// Absent while a call of [`Server::work`] has it.
    work: RefCell<Option<Work>>,
    /// Something happened since the last round of the work began.
    more: Cell<bool>,
}

#[wasm_bindgen]
impl Server {
    /// Open the store and start all services. `settings` is the JSON of the
    /// settings of a server, and `bindings` has the secrets by their names.
    ///
    /// A panic leaves the module in an unknown state, and every request that
    /// waits would wait forever. So it calls `abort`, which has to end the
    /// object.
    pub async fn open(
        storage: DurableObjectStorage,
        settings: String,
        bindings: JsValue,
        abort: Function,
    ) -> Result<Server, JsError> {
        let abort = SendWrapper::new(abort);
        std::panic::set_hook(Box::new(move |info| {
            let _ = abort.call1(&JsValue::NULL, &info.to_string().into());
        }));
        log::start();
        // This future is too large for the stack of the caller.
        let server = Box::pin(open(storage, &settings, SendWrapper::new(bindings)));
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

    /// Do the work that is due and that no request asks for, up to a limit.
    /// Call this after each request. If a call is running, it goes on for this
    /// one, and this one ends at once.
    pub async fn work(&self) {
        self.more.set(true);
        let Some(mut work) = self.work.take() else {
            return;
        };
        let reactor = self.runtime.reactor();
        while self.more.replace(false) {
            work.settle(|| reactor.is_busy()).await;
        }
        self.work.replace(Some(work));
    }

    /// What the server used since its start, as JSON: the bytes of memory, and
    /// the rows that the database read and wrote.
    pub fn usage(&self) -> String {
        let rows = self.store.sql().rows();
        let memory = core::arch::wasm32::memory_size(0) * 64 * 1024;
        serde_json::json!({ "memory": memory, "read": rows.read, "written": rows.written })
            .to_string()
    }

    /// End the object as an error in the program does. The tests call it. No
    /// request can.
    pub fn panic(&self) {
        panic!("a test ends this object");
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

fn opens_socket(request: &Request) -> bool {
    let upgrade = request.headers().get(header::UPGRADE);
    upgrade.is_some_and(|to| to.as_bytes().eq_ignore_ascii_case(b"websocket"))
}

async fn open(
    storage: DurableObjectStorage,
    settings: &str,
    bindings: SendWrapper<JsValue>,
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

    let store = Arc::new(ph_store_object::open(storage)?);
    let node = config.node.clone();
    let parts =
        ph_runtime::Parts::in_store(store.clone(), key, account, Registry::new(), node).await?;
    let runtime = Runtime::assemble(parts).await?;
    let streams = Arc::new(Semaphore::new(config.server.limits.max_streams()));
    let mut parts = Parts::new(config, &runtime);
    parts.variables = Variables::new(move |name| read(name).map(Into::into));
    let services = Services::build(parts).await?;
    Ok(Server {
        store,
        router: services.router(),
        streams,
        work: RefCell::new(Some(work(&runtime, services))),
        more: Cell::new(false),
        runtime,
    })
}
/// The background work of both. It keeps the services as long as the object
/// lives, because the platform ends an object without a word.
fn work(runtime: &Runtime, services: Embedded) -> Work {
    let (news, growth) = (services.news(), runtime.reactor().growth().clone());
    let own = runtime.duties();
    let all = move || own.iter().cloned().chain(services.duties()).collect();
    Work::new(all, &news, &growth)
}
