//! Runs the code of model packages. A module in WebAssembly runs in the
//! interpreter of the program. A model in JavaScript runs in QuickJS, which is
//! a second WebAssembly module of the Worker. `js/quickjs.mjs` starts it.
use anyhow::anyhow;
use js_sys::Uint8Array;
use ph_model_js::{QuickJsAnswer, QuickJsInstance, QuickJsModule, QuickJsOptions};
use ph_packages::{PackageLoader, verify_files};
use ph_runtime::{Aside, Models};
use ph_sdk::Registry;
use send_wrapper::SendWrapper;
use serde_json::Value;
use std::sync::Arc;
use wasm_bindgen::prelude::*;

/// The memory of one model. The isolate has 128 MB for everything in it, so a
/// model has to fail long before the program does.
const MEMORY: usize = 32 * 1024 * 1024;

#[wasm_bindgen]
extern "C" {
    /// The class `Engines` of `js/quickjs.mjs`.
    pub type Engines;
    #[wasm_bindgen(method, catch)]
    fn open(this: &Engines) -> Result<Engine, JsValue>;

    /// The class `Engine` of `js/quickjs.mjs`.
    type Engine;
    #[wasm_bindgen(method, catch)]
    fn start(
        this: &Engine,
        bundle: &Uint8Array,
        work: f64,
        heap: usize,
        stack: usize,
    ) -> Result<u32, JsValue>;
    #[wasm_bindgen(method, catch)]
    fn call(this: &Engine, request: &Uint8Array, time: f64, part: f64) -> Result<u32, JsValue>;
    #[wasm_bindgen(method)]
    fn left(this: &Engine) -> f64;
    /// The answer of the last call.
    #[wasm_bindgen(method)]
    fn output(this: &Engine) -> Vec<u8>;
    #[wasm_bindgen(method)]
    fn close(this: &Engine);

    /// One package of the deployment.
    pub type Files;
    /// Its `powerhouse.json`.
    #[wasm_bindgen(method, getter)]
    fn manifest(this: &Files) -> Vec<u8>;
    /// One file, if the storage has it.
    #[wasm_bindgen(method, catch)]
    fn file(this: &Files, path: &str) -> Result<Option<Vec<u8>>, JsValue>;
}

struct Module(SendWrapper<Engines>);
impl QuickJsModule for Module {
    fn instance(&self) -> Result<Box<dyn QuickJsInstance>, String> {
        let engine = self.0.open().map_err(reason)?;
        Ok(Box::new(Instance(SendWrapper::new(engine))))
    }
}

struct Instance(SendWrapper<Engine>);
impl Instance {
    fn answer(&self, status: Result<u32, JsValue>) -> Result<QuickJsAnswer, String> {
        let status = status.map_err(reason)?;
        let text = self.0.output();
        Ok(QuickJsAnswer { status, text })
    }
}
impl QuickJsInstance for Instance {
    fn start(
        &mut self,
        bundle: &[u8],
        work: u64,
        heap_bytes: usize,
        stack_bytes: usize,
    ) -> Result<QuickJsAnswer, String> {
        let bundle = Uint8Array::from(bundle);
        let status = self.0.start(&bundle, work as f64, heap_bytes, stack_bytes);
        self.answer(status)
    }
    fn call(&mut self, request: &[u8], time: f64, left: &mut f64) -> Result<QuickJsAnswer, String> {
        let status = self.0.call(&Uint8Array::from(request), time, *left);
        let answer = self.answer(status)?;
        // Another status ends the engine, or it did not run.
        if answer.status == 0 {
            *left = self.0.left();
        }
        Ok(answer)
    }
}
impl Drop for Instance {
    fn drop(&mut self) {
        self.0.close();
    }
}

fn reason(error: JsValue) -> String {
    let error = error.dyn_into::<js_sys::Error>();
    error.map_or_else(|_| "unknown".into(), |error| error.message().into())
}

/// What this host brings to the runtime. A package that cannot be read does not
/// stop the others.
pub fn of(quickjs: Engines, packages: Vec<Files>) -> Models {
    let mut loader = PackageLoader::default();
    loader.quickjs = Some(QuickJsOptions {
        module: Some(Arc::new(Module(SendWrapper::new(quickjs)))),
        ..Default::default()
    });
    loader.max_memory_bytes = Some(MEMORY);
    let (mut verified, mut aside) = (vec![], vec![]);
    for (index, package) in packages.iter().enumerate() {
        let manifest = package.manifest();
        let read = |path: &str| {
            let file = package.file(path).map_err(reason).transpose();
            let file = file.unwrap_or_else(|| Err("the storage does not have it".into()));
            file.map_err(|e| ph_model::ModelError::Unavailable(format!("no file {path}: {e}")))
        };
        match verify_files(&manifest, read) {
            Ok(package) => verified.push(package),
            Err(error) => {
                let json: Option<Value> = serde_json::from_slice(&manifest).ok();
                let name = json.as_ref().and_then(|json| json["name"].as_str());
                aside.push(Aside {
                    package: name.map_or_else(|| format!("number {}", index + 1), Into::into),
                    reason: anyhow!(error).context("its stored files are not valid"),
                });
            }
        }
    }
    Models {
        registry: Registry::new(),
        packages: verified,
        aside: Some(aside),
        files: None,
        companion: false,
        loader,
    }
}
