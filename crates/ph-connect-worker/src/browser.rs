//! JS entrypoint for a dedicated or shared browser worker. A second worker
//! cannot claim the same store without an independent PGlite writer fence.
use super::*;
use js_sys::Function;
use p256::{ecdsa::SigningKey, pkcs8::DecodePrivateKey};
use ph_identity::{AppKey, Claims, IssuedCredentials, device_address, verify_credential};
use ph_model::ModelError;
use ph_sdk::{CancellationToken, Event, Reactor, Registry};
use ph_signing::{Identity, User};
use ph_store_browser::{BrowserStore, PGlite};
use std::sync::Arc;
use wasm_bindgen::prelude::*;
use wasm_bindgen_futures::spawn_local;
mod files;
mod signers;

#[wasm_bindgen]
extern "C" {
    #[wasm_bindgen(catch,js_name=phModelCall)]
    fn call_guest(host: u32, request: &str) -> std::result::Result<String, JsValue>;
    #[wasm_bindgen(js_namespace = console)]
    fn warn(message: &str);
}
/// An error with the answer of the server that caused it, if there was one.
fn failure(e: &anyhow::Error) -> JsValue {
    let value = error(format!("{e:#}"));
    if let Some(refused) = e.downcast_ref::<ph_sync_graphql::Refused>() {
        let set = |key: &str, to: JsValue| js_sys::Reflect::set(&value, &key.into(), &to).is_ok();
        set("status", refused.status.into());
        if let Some(code) = &refused.code {
            set("code", code.into());
        }
    }
    value
}
fn invoke(host: u32, request: Value) -> ph_model::Result<Value> {
    let reply =
        call_guest(host, &request.to_string()).map_err(|e| ModelError::Host(format!("{e:?}")))?;
    let reply = serde_json::from_str(&reply).map_err(|e| ModelError::Host(e.to_string()))?;
    ph_model_js::decode_reply(reply)
}
fn registry(input: &str, document_drive: bool) -> Result<Registry> {
    let mut registry = Registry::new();
    for pkg in serde_json::from_str::<Vec<Value>>(input)? {
        let handle = u32::try_from(
            pkg["handle"]
                .as_u64()
                .context("missing model host handle")?,
        )?;
        registry.register_all(ph_model_js::bind(pkg["models"].clone(), move |request| {
            invoke(handle, request)
        })?)?;
    }
    for model in [
        ph_sdk::system_models::drive()?,
        ph_sdk::system_models::group()?,
    ] {
        if registry.latest(model.id()).is_none() {
            registry.register(model)?;
        }
    }
    if document_drive
        && registry
            .latest(ph_sdk::system_models::document_drive::ID)
            .is_none()
    {
        registry.register(ph_sdk::system_models::document_drive::model()?)?;
    }
    // As for drives, a package can have its own model of the same type.
    #[cfg(feature = "workflows")]
    for model in ph_sdk::system_models::workflows()? {
        if registry.latest(model.id()).is_none() {
            registry.register(model)?;
        }
    }
    Ok(registry)
}
fn error(e: impl std::fmt::Display) -> JsValue {
    js_sys::Error::new(&e.to_string()).into()
}

fn decode_key(der: &[u8]) -> Result<AppKey> {
    Ok(AppKey::from_signing_key(
        SigningKey::from_pkcs8_der(der).map_err(|_| anyhow::anyhow!("invalid worker key"))?,
    ))
}

fn now() -> i64 {
    (js_sys::Date::now() / 1000.) as i64
}

/// Supplied by the worker project's authority adapter. RPC clients can
/// request a session, but cannot provide proofs or choose a trust policy.
#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Session {
    credential: Value,
    #[serde(default)]
    issued: Vec<Value>,
    #[serde(default)]
    strict: bool,
    valid_until: Option<i64>,
}
impl Session {
    fn validate(&self, key: &AppKey, user: &User) -> Result<(IssuedCredentials, i64)> {
        let claims = verify_credential(&self.credential, now())?;
        ensure!(
            claims.app_key == key.did()
                && claims.address.eq_ignore_ascii_case(&user.address)
                && claims.network_id == user.network_id
                && claims.chain_id == user.chain_id as u64,
            "IdentityMismatch"
        );
        let limit = claims.expires_at.context("credential has no expiration")?;
        let end = limit.min(self.valid_until.unwrap_or(limit));
        ensure!(end > now(), "SessionExpiredError");
        let trust = IssuedCredentials::default();
        trust.record(&self.credential)?;
        for proof in &self.issued {
            trust.record(proof)?;
        }
        Ok((trust, end))
    }
}

#[wasm_bindgen]
pub struct WorkerReactor {
    service: Service,
    key: AppKey,
    stop: CancellationToken,
    cleanup: Arc<tokio::sync::Mutex<()>>,
    /// The next instance waits for it too.
    resuming: Arc<tokio::sync::Mutex<()>>,
    expires: Option<i64>,
    changed: Vec<ph_sdk::ModelChange>,
}
#[derive(serde::Deserialize)]
struct RunningModel {
    id: String,
    version: u32,
}
impl WorkerReactor {
    #[allow(clippy::too_many_arguments)]
    async fn build(
        handle: u32,
        der: &[u8],
        user: &str,
        bindings: &str,
        proof: Option<String>,
        document_drive: bool,
        protocol: &ph_sdk::Protocol,
        previous: ph_sdk::ModelSet,
        max_rewind: Option<u32>,
        credentials: Option<u32>,
    ) -> Result<Self> {
        let key = decode_key(der)?;
        let user = serde_json::from_str::<Option<User>>(user)?.unwrap_or_else(|| User {
            address: device_address(key.did()),
            network_id: "eip155".into(),
            chain_id: 1,
        });
        ensure!(
            user.chain_id > 0 && !user.address.is_empty() && !user.network_id.is_empty(),
            "invalid worker identity"
        );
        let registry = registry(bindings, document_drive)?;
        let mut config = ph_sdk::reactor::Config {
            replay: protocol.resolve()?,
            ..Default::default()
        };
        if let Some(limit) = max_rewind {
            ensure!(limit > 0, "maxRewind must be positive");
            config.max_rewind = limit as usize;
        }
        // Without enforcement no decision needs the account of a signer.
        let credentials = credentials.filter(|_| config.replay.auth_enforcement);
        let mut builder = Reactor::builder(registry.clone()).config(config);
        let mut expires = None;
        let mut signers = None;
        let stop = CancellationToken::new();
        let mut names = None;
        let store = Arc::new(BrowserStore::open(Arc::new(PGlite(handle))).await?);
        if let Some(proof) = proof {
            let session: Session = serde_json::from_str(&proof)?;
            let (trust, end) = session.validate(&key, &user)?;
            expires = Some(end);
            signers = Some((trust, session.strict));
        }
        if signers.is_some() || credentials.is_some() {
            let (issued, strict) = signers.unwrap_or_default();
            let trust = Arc::new(signers::Signers {
                own: Claims {
                    address: user.address.clone(),
                    chain_id: user.chain_id as u64,
                    network_id: user.network_id.clone(),
                    app_key: key.did().to_owned(),
                    expires_at: None,
                },
                issued,
                strict,
                service: credentials,
                store: store.clone(),
                stop: stop.clone(),
                asked: Default::default(),
                found: Default::default(),
            });
            builder = builder.trust(trust.clone());
            names = credentials.map(|_| trust);
        }
        let reactor = builder
            .store(store)
            .identity(Identity::from_key(key.signing_key(), "Connect", user))
            .build()?;
        let revoked = stop.clone();
        let reactor = reactor.with_author(reactor.identity().clone(), move || {
            ensure!(!revoked.is_cancelled(), "SessionClosedError");
            ensure!(expires.is_none_or(|end| now() < end), "SessionExpiredError");
            Ok(())
        });
        reactor.verify_profile().await?;
        let policy = ph_sdk::ModelPolicy {
            previous,
            ..Default::default()
        };
        let report = ph_sdk::check_models(&reactor, &policy).await?;
        let service = Service::new(Client::new(reactor));
        service.sync.recover_reactor().await?;
        let cleanup = clean_up(service.client.reactor().clone(), stop.clone());
        if let Some(names) = names {
            let reactor = service.client.reactor().clone();
            signers::name_later(reactor, names, cleanup.clone());
        }
        Ok(Self {
            cleanup,
            resuming: Arc::default(),
            service,
            key,
            stop,
            expires,
            changed: report.changed,
        })
    }
}

/// A browser has no command line, so the worker makes its own store smaller.
/// The lock is held while records change.
fn clean_up(reactor: Reactor, stop: CancellationToken) -> Arc<tokio::sync::Mutex<()>> {
    const FIRST_MS: u32 = 60_000;
    const INTERVAL_MS: u32 = 60 * 60_000;
    let active = Arc::new(tokio::sync::Mutex::new(()));
    let lock = active.clone();
    spawn_local(async move {
        let mut wait = FIRST_MS;
        while stop
            .run_until_cancelled(gloo_timers::future::TimeoutFuture::new(wait))
            .await
            .is_some()
        {
            let _active = lock.lock().await;
            if let Err(e) = reactor.compact(|| stop.is_cancelled()).await {
                warn(&format!("old records were not removed: {e:#}"));
            }
            wait = INTERVAL_MS;
        }
    });
    active
}

#[wasm_bindgen]
impl WorkerReactor {
    #[wasm_bindgen(js_name=appKey)]
    pub fn app_key(mut der: Vec<u8>) -> std::result::Result<String, JsValue> {
        let key = decode_key(&der);
        der.fill(0);
        key.map(|key| key.did().to_owned()).map_err(error)
    }
    /// `running` lists the models of the instance that this one replaces.
    /// Removing one of them is refused while stored history uses it.
    #[wasm_bindgen(js_name=open)]
    #[allow(clippy::too_many_arguments)]
    pub async fn open(
        handle: u32,
        key: Vec<u8>,
        user: String,
        bindings: String,
        proof: Option<String>,
        document_drive: bool,
        protocol: Option<String>,
        running: Option<String>,
        max_attachment_bytes: Option<f64>,
        max_rewind: Option<u32>,
        guests_only: Option<bool>,
        credentials: Option<u32>,
    ) -> std::result::Result<WorkerReactor, JsValue> {
        let mut key = key;
        let result = async {
            let protocol = protocol
                .as_deref()
                .map(serde_json::from_str::<ph_sdk::Protocol>)
                .transpose()?
                .unwrap_or_default();
            let running: Vec<RunningModel> = running
                .as_deref()
                .map(serde_json::from_str)
                .transpose()?
                .unwrap_or_default();
            Self::build(
                handle,
                &key,
                &user,
                &bindings,
                proof,
                document_drive,
                &protocol,
                running.into_iter().map(|m| (m.id, m.version)).collect(),
                max_rewind,
                credentials,
            )
            .await
            .map(|mut open| {
                if let Some(limit) = max_attachment_bytes {
                    open.service.max_attachment_bytes = limit as u64;
                }
                open.service.guests_only = guests_only.unwrap_or(false);
                open
            })
        }
        .await;
        key.fill(0);
        result.map_err(error)
    }
    pub fn info(&self) -> String {
        let reactor = self.service.client.reactor();
        let replay = reactor.config().replay;
        let read_only = reactor.read_only_models();
        let changed: Vec<_> = self
            .changed
            .iter()
            .filter(|c| !c.effects.is_empty())
            .map(
                |c| json!({"documentType":c.document_type,"version":c.version,"effects":c.effects}),
            )
            .collect();
        json!({"readOnlyModels":read_only,"changedModels":changed,"models":self.service.models(),"key":self.key.did(),"protocol":PROTOCOL_VERSION,"user":reactor.identity().user(),"validUntil":self.expires,"featureFlags":ph_sdk::FeatureFlags::from(replay),"replayFingerprint":replay.fingerprint()}).to_string()
    }
    #[wasm_bindgen(js_name=seedLocalDrives)]
    pub async fn seed_local_drives(&self, input: String) -> std::result::Result<(), JsValue> {
        let result = async {
            self.service.client.reactor().check_author()?;
            for drive in serde_json::from_str::<Vec<ph_sdk::seed::DriveDeclaration>>(&input)? {
                drive.seed_once(&self.service.client).await?;
            }
            Ok::<(), anyhow::Error>(())
        }
        .await;
        result.map_err(error)
    }
    pub fn token(&self, audience: Option<String>) -> std::result::Result<String, JsValue> {
        self.service
            .client
            .reactor()
            .check_author()
            .map_err(error)?;
        let start = now();
        let lifetime = self
            .expires
            .filter(|end| *end > start)
            .ok_or_else(|| error("SessionRequiredError"))?
            - start;
        let user = self.service.client.reactor().identity().user();
        self.key
            .bearer(
                &user.address,
                &user.network_id,
                user.chain_id as u64,
                start,
                lifetime.min(60) as u64,
                audience.as_deref(),
            )
            .map_err(error)
    }
    #[wasm_bindgen(js_name=installProcessors)]
    pub async fn install_processors(&self, input: String) -> std::result::Result<(), JsValue> {
        self.service
            .processors
            .install(self.service.client.reactor(), &input)
            .await
            .map_err(error)
    }
    #[wasm_bindgen(js_name=runProcessor)]
    pub async fn run_processor(&self, name: Option<String>) -> std::result::Result<(), JsValue> {
        use ph_processors::Task;
        let processors = &self.service.processors;
        let token = processors.token();
        if let Some(name) = name {
            processors
                .runner(&name)
                .map_err(error)?
                .run(token)
                .await
                .map_err(error)
        } else {
            processors.priority.run(token).await.map_err(error)
        }
    }
    #[wasm_bindgen(js_name=stopProcessors)]
    pub fn stop_processors(&self) {
        self.service.processors.token().cancel();
    }
    pub async fn call(
        &self,
        session: String,
        method: String,
        args: String,
    ) -> std::result::Result<String, JsValue> {
        self.service
            .client
            .reactor()
            .check_author()
            .map_err(error)?;
        let start = ph_rt::time::Instant::now();
        let result = if method == "page" {
            self.service.next(&session, &args).await
        } else {
            self.service
                .call(
                    &session,
                    &method,
                    serde_json::from_str(&args).map_err(error)?,
                )
                .await
        };
        if session != "network" && !method.starts_with("internal.") {
            self.service.processors.priority.request(start.elapsed());
        }
        result.map(|v| v.to_string()).map_err(|e| failure(&e))
    }
    /// Only the owning worker sees the database adapter and network callback.
    pub async fn transfer(
        &self,
        channel_id: &str,
        url: Option<String>,
        authenticated: bool,
        mode: &str,
        callback: Function,
    ) -> std::result::Result<String, JsValue> {
        files::transfer(
            &self.service,
            channel_id,
            url.as_deref(),
            authenticated,
            mode,
            callback,
        )
        .await
        .map(|r| r.to_string())
        .map_err(error)
    }
    pub async fn attachment(
        &self,
        session: String,
        method: String,
        args: String,
        bytes: Vec<u8>,
    ) -> std::result::Result<String, JsValue> {
        self.service
            .attachment(
                &session,
                &method,
                &serde_json::from_str(&args).map_err(error)?,
                &bytes,
            )
            .await
            .map(|v| v.to_string())
            .map_err(error)
    }
    /// See [`Service::index_files`].
    #[wasm_bindgen(js_name=indexFiles)]
    pub async fn index_files(&self) -> std::result::Result<bool, JsValue> {
        self.service.index_files().await.map_err(error)
    }
    /// See [`Service::erased_files`].
    #[wasm_bindgen(js_name=erasedFiles)]
    pub async fn erased_files(&self) -> std::result::Result<String, JsValue> {
        let found = self.service.erased_files().await.map_err(error)?;
        Ok(json!({"unused":found.unused,"waits":found.waits}).to_string())
    }
    #[wasm_bindgen(js_name=forgetErased)]
    pub async fn forget_erased(&self, hashes: String) -> std::result::Result<(), JsValue> {
        let hashes: Vec<String> = serde_json::from_str(&hashes).map_err(error)?;
        self.service.forget_erased(&hashes).await.map_err(error)
    }
    pub fn forget(&self, session: &str) {
        self.service.forget(session);
    }
    /// Emit identifiers to worker glue only. It resolves the current
    /// authorized state for each interested port before sending an event.
    pub fn listen(&self, cb: Function) {
        let mut events = self.service.client.reactor().subscribe();
        let stop = self.stop.clone();
        spawn_local(async move {
            loop {
                let event = tokio::select! {biased;_=stop.cancelled()=>break,e=events.recv()=>e};
                let value = match event {
                    Ok(Event::Document {
                        key,
                        change,
                        related,
                    }) => json!({"key":key,"type":change,"related":related}),
                    Ok(Event::Purged {
                        id,
                        document_type,
                        applied_deletion,
                        // The user of this browser can read everything in it.
                        audience: _,
                    }) => {
                        json!({"type":"PURGED","id":id,"documentType":document_type,"appliedDeletion":applied_deletion})
                    }
                    Ok(Event::SignatureRefused {
                        key,
                        scope,
                        action_id,
                        path,
                        code,
                        scheme,
                    }) => json!({
                        "type":"SIGNATURE_REFUSED","key":key,"scope":scope,"actionId":action_id,"path":path,"code":code,"scheme":scheme
                    }),
                    Ok(Event::Job { id, key, status }) => {
                        json!({"type":"JOB","id":id,"key":key,"status":status})
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                    Ok(Event::Missed) | Err(_) => json!({"type":"RESYNC"}),
                };
                if cb
                    .call1(&JsValue::UNDEFINED, &JsValue::from_str(&value.to_string()))
                    .is_err()
                {
                    break;
                }
            }
        });
    }
    /// Go on with what peers sent before the end of the last instance. Many
    /// documents can wait for a model, and their channel is locked meanwhile, so
    /// the host calls this after its start and does not wait for it.
    pub fn resume(&self) {
        let (sync, stop) = (self.service.sync.clone(), self.stop.clone());
        let active = self.resuming.clone();
        spawn_local(async move {
            // It is held until the last commit ended.
            let _active = active.lock().await;
            if let Err(e) = sync.resume_channels(&stop).await {
                warn(&format!(
                    "received operations wait for the next start: {e:#}"
                ));
            }
        });
    }
    pub async fn drain(&self) -> std::result::Result<(), JsValue> {
        self.stop_processors();
        self.stop.cancel();
        // The next instance opens the same store. Let the last commit end.
        drop(self.cleanup.lock().await);
        drop(self.resuming.lock().await);
        self.service
            .client
            .reactor()
            .recover()
            .await
            .map(|_| ())
            .map_err(error)
    }
}
