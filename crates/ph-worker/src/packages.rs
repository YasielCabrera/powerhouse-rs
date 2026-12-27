//! Runs the code of packages in isolates that the platform loads (Dynamic
//! Workers), or in processes of a companion. `isolate-host.mjs` and
//! `companion-host.mjs` of ph-extensions are the other sides.
use anyhow::{Result, anyhow};
use js_sys::{Array, Object, Promise, Reflect, Uint8Array};
use ph_extensions::{
    Hosts, Output,
    isolate::{
        Companion, CompanionModels, IsolateCode, IsolateEvents, IsolateHost, IsolatePort, Isolates,
        ModuleKind,
    },
};
use ph_http::{Egress, Url};
use ph_store::Store;
use send_wrapper::SendWrapper;
use std::sync::Arc;
use wasm_bindgen::prelude::*;

#[wasm_bindgen]
extern "C" {
    /// The class `Isolates` of `isolate-host.mjs`, or `Companion` of
    /// `companion-host.mjs`.
    #[wasm_bindgen(js_name = Isolates)]
    pub type Loader;
    #[wasm_bindgen(method, catch)]
    fn open(this: &Loader, code: PackageCode, sink: PackageSink) -> Result<Isolate, JsValue>;

    type Isolate;
    /// It gives its answer and each error to the sink.
    #[wasm_bindgen(method)]
    fn request(this: &Isolate, id: f64, text: &str) -> Promise;
    #[wasm_bindgen(method)]
    fn answer(this: &Isolate, call: f64, text: &str);
    #[wasm_bindgen(method)]
    fn cancel(this: &Isolate, id: f64);
    #[wasm_bindgen(method)]
    fn close(this: &Isolate);
}

/// `object` is the name of the object. An isolate of another one never answers.
pub fn host(
    loader: Loader,
    companion: Companion,
    object: String,
    store: Arc<dyn Store>,
) -> Arc<IsolateHost> {
    IsolateHost::new(platform(loader, &object), companion, store)
}
/// Who runs the models that need Node.
pub fn models(
    companion: &Companion,
    store: Arc<dyn Store>,
    output: Output,
) -> Option<Arc<CompanionModels>> {
    let Companion::On(isolates) = companion else {
        return None;
    };
    Some(CompanionModels::new(isolates.clone(), store, output))
}
/// `wanted` is the setting, and `loader` is what the deployment has.
pub fn companion(wanted: bool, loader: Option<Loader>, object: &str) -> Companion {
    match (wanted, loader) {
        (false, _) => Companion::Off,
        (true, None) => Companion::Missing,
        (true, Some(loader)) => Companion::On(platform(loader, object)),
    }
}
fn platform(loader: Loader, object: &str) -> Arc<Platform> {
    Arc::new(Platform {
        loader: SendWrapper::new(loader),
        object: object.into(),
    })
}
struct Platform {
    loader: SendWrapper<Loader>,
    object: Arc<str>,
}
impl Isolates for Platform {
    fn open(&self, code: Arc<IsolateCode>, events: IsolateEvents) -> Result<Arc<dyn IsolatePort>> {
        let object = self.object.clone();
        let opened = self
            .loader
            .open(PackageCode { object, code }, PackageSink(events));
        let isolate = opened.map_err(|error| anyhow!("the code cannot start: {error:?}"))?;
        Ok(Arc::new(Port(SendWrapper::new(isolate))))
    }
}
struct Port(SendWrapper<Isolate>);
impl IsolatePort for Port {
    fn request(&self, id: u64, text: &str) {
        let _ = self.0.request(id as f64, text);
    }
    fn answer(&self, call: u64, text: &str) {
        self.0.answer(call as f64, text);
    }
    fn cancel(&self, id: u64) {
        self.0.cancel(id as f64);
    }
    fn close(&self) {
        self.0.close();
    }
}

/// What the isolate of an export needs.
#[wasm_bindgen]
pub struct PackageCode {
    object: Arc<str>,
    code: Arc<IsolateCode>,
}
#[wasm_bindgen]
impl PackageCode {
    #[wasm_bindgen(getter)]
    pub fn name(&self) -> String {
        format!("{}/{}", self.object, self.code.name())
    }
    #[wasm_bindgen(getter)]
    pub fn session(&self) -> String {
        self.code.token().into()
    }
    #[wasm_bindgen(getter)]
    pub fn package(&self) -> String {
        self.code.package().into()
    }
    #[wasm_bindgen(getter)]
    pub fn environment(&self) -> String {
        self.code.environment().into()
    }
    /// The list of `extensionNetwork` as JSON.
    #[wasm_bindgen(getter)]
    pub fn network(&self) -> Option<String> {
        let hosts = self.code.network()?;
        // A list of texts is always valid JSON.
        serde_json::to_string(hosts).ok()
    }
    /// Where the package has its tables, as JSON.
    #[wasm_bindgen(getter)]
    pub fn tables(&self) -> Option<String> {
        serde_json::to_string(self.code.tables()?).ok()
    }
    /// In milliseconds.
    #[wasm_bindgen(getter)]
    pub fn compute(&self) -> f64 {
        self.code.compute().as_millis() as f64
    }
    /// The digest of the package.
    #[wasm_bindgen(getter)]
    pub fn digest(&self) -> Result<String, JsError> {
        self.code.digest().map_err(shown)
    }
    #[wasm_bindgen(getter)]
    pub fn kind(&self) -> String {
        self.code.kind().into()
    }
    #[wasm_bindgen(getter, js_name = heapMb)]
    pub fn heap_mb(&self) -> u32 {
        self.code.heap_mb()
    }
    /// The most bytes of one message.
    #[wasm_bindgen(getter)]
    pub fn limit(&self) -> f64 {
        self.code.limit() as f64
    }
    /// Whether the log takes the console.
    #[wasm_bindgen(getter)]
    pub fn log(&self) -> bool {
        self.code.log()
    }
    /// The file of the package with this digest, or its manifest.
    pub fn file(&self, digest: &str) -> Result<Vec<u8>, JsError> {
        let file = self.code.file(digest).map_err(shown)?;
        Ok(file.into_owned())
    }
    /// Pairs of a name and a module.
    pub fn modules(&self) -> Result<Array, JsValue> {
        let modules = self.code.modules().into_iter().map(|module| {
            let content: JsValue = match module.kind {
                ModuleKind::Wasm => Uint8Array::from(&*module.bytes).buffer().into(),
                ModuleKind::Json => js_sys::JSON::parse(&String::from_utf8_lossy(&module.bytes))?,
                ModuleKind::Js | ModuleKind::CommonJs => {
                    String::from_utf8_lossy(&module.bytes).as_ref().into()
                }
            };
            let entry = Object::new();
            Reflect::set(&entry, &module.kind.name().into(), &content)?;
            Ok(Array::of2(&module.name.into(), &entry))
        });
        modules.collect()
    }
}

/// What an isolate sends to the server.
#[wasm_bindgen]
pub struct PackageSink(IsolateEvents);
#[wasm_bindgen]
impl PackageSink {
    pub fn receive(&self, id: f64, text: &str) {
        self.0.receive(id as u64, text);
    }
    pub fn call(&self, id: f64, text: &str) -> Result<f64, JsError> {
        let call = self.0.call(id as u64, text).map_err(shown)?;
        Ok(call as f64)
    }
    pub fn message(&self, text: &str) {
        self.0.message(text);
    }
    pub fn away(&self, reason: &str) {
        self.0.away(reason);
    }
    pub fn rest(&self) -> bool {
        self.0.rest()
    }
    pub fn leave(&self) {
        self.0.leave();
    }
    pub fn note(&self, text: &str) -> Result<(), JsError> {
        self.0.note(text).map_err(shown)
    }
    pub fn log(&self, level: &str, text: &str) {
        self.0.log(level, text);
    }
    pub fn lost(&self, reason: &str) {
        self.0.lost(reason);
    }
    pub async fn reopen(&self) -> Result<(), JsError> {
        self.0.reopen().await.map_err(shown)
    }
}
fn shown(error: anyhow::Error) -> JsError {
    JsError::new(&error.to_string())
}

/// Why a package may not send a request to this URL. `network` is the one of
/// [`PackageCode::network`].
pub fn refusal(url: &str, network: Option<&str>) -> Option<String> {
    let check = || -> Result<()> {
        let url = Url::parse(url)?;
        Egress::public(&url)?;
        if let Some(list) = network {
            let names: Vec<String> = serde_json::from_str(list)?;
            let host = url.host_str().unwrap_or_default();
            anyhow::ensure!(
                Hosts::new(&names)?.allows(host),
                "extensionNetwork does not permit the host {host} to the package"
            );
        }
        Ok(())
    };
    check().err().map(|error| error.to_string())
}
