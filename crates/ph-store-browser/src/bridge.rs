use super::*;
use async_trait::async_trait;
use ph_store::{Result, StoreError};
fn backend(e: impl std::fmt::Display) -> StoreError {
    StoreError::Backend(e.to_string())
}
use futures::channel::oneshot;
use wasm_bindgen::prelude::*;
use wasm_bindgen_futures::{JsFuture, spawn_local};

#[wasm_bindgen]
extern "C" {
    #[wasm_bindgen(catch,js_name=phJournal)]
    fn journal(
        handle: u32,
        method: &str,
        payload: &str,
    ) -> std::result::Result<js_sys::Promise, JsValue>;
}

/// Only an integer crosses into Send futures. JS handles and promises are
/// created and polled exclusively on the worker's own event loop.
pub struct PGlite(pub u32);
impl PGlite {
    async fn invoke(&self, method: &'static str, request: String) -> Result<String> {
        let (tx, rx) = oneshot::channel();
        let handle = self.0;
        spawn_local(async move {
            let result = async {
                let promise = journal(handle, method, &request)?;
                JsFuture::from(promise)
                    .await?
                    .as_string()
                    .ok_or_else(|| JsValue::from_str("invalid PGlite reply"))
            }
            .await
            .map_err(|e: JsValue| backend(format!("{e:?}")));
            let _ = tx.send(result);
        });
        rx.await.map_err(backend)?
    }
}
#[async_trait]
impl Journal for PGlite {
    async fn load(&self) -> Result<Loaded> {
        serde_json::from_str(&self.invoke("load", String::new()).await?).map_err(backend)
    }
    fn groups(&self) -> bool {
        true
    }
    async fn persist(&self, expected: &str, delta: Delta) -> Result<String> {
        let payload = serde_json::to_string(&(expected, delta)).map_err(backend)?;
        self.invoke("commit", payload).await
    }
}
