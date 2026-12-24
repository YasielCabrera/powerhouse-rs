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
    /// Reads a table in pages. Each one starts after the last row before it.
    async fn read(
        &self,
        rows: &mut Vec<Row>,
        table: &'static str,
        key: fn(&Row) -> Vec<&String>,
    ) -> Result<()> {
        loop {
            let after = rows.last().map(key).unwrap_or_default();
            let request = serde_json::to_string(&after).map_err(backend)?;
            let page: Vec<Row> =
                serde_json::from_str(&self.invoke(table, request).await?).map_err(backend)?;
            if page.is_empty() {
                return Ok(());
            }
            rows.extend(page);
        }
    }
}
type Row = (String, String, String);
#[async_trait]
impl Journal for PGlite {
    async fn load(&self) -> Result<Loaded> {
        let mut loaded: Loaded =
            serde_json::from_str(&self.invoke("load", String::new()).await?).map_err(backend)?;
        let Delta {
            records, events, ..
        } = &mut loaded.data;
        self.read(records, "records", |(namespace, key, _)| {
            vec![namespace, key]
        })
        .await?;
        self.read(events, "events", |(ordinal, ..)| vec![ordinal])
            .await?;
        Ok(loaded)
    }
    fn groups(&self) -> bool {
        true
    }
    async fn persist(&self, expected: &str, delta: Delta) -> Result<String> {
        let payload = serde_json::to_string(&(expected, delta)).map_err(backend)?;
        self.invoke("commit", payload).await
    }
}
