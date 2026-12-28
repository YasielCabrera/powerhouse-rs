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
    /// Reads a table in pages. Each one starts after the last row before it,
    /// and `keep` takes its rows before the next one arrives.
    async fn read(
        &self,
        table: &'static str,
        key: fn(&Row) -> Vec<&String>,
        mut keep: impl FnMut(Row) -> Result<()> + Send,
    ) -> Result<()> {
        let mut request = "[]".to_owned();
        loop {
            let page: Vec<Row> =
                serde_json::from_str(&self.invoke(table, request).await?).map_err(backend)?;
            let Some(last) = page.last() else {
                return Ok(());
            };
            request = serde_json::to_string(&key(last)).map_err(backend)?;
            page.into_iter().try_for_each(&mut keep)?;
        }
    }
}
type Row = (String, String, String);
#[derive(serde::Deserialize)]
struct Start {
    version: u32,
    position: String,
    data: Head,
}
#[derive(serde::Deserialize)]
struct Head {
    head: String,
    purged: Vec<String>,
}
#[async_trait]
impl Journal for PGlite {
    async fn load(&self) -> Result<Loaded> {
        let start = self.invoke("load", String::new()).await?;
        let start: Start = serde_json::from_str(&start).map_err(backend)?;
        let mut data = Contents::new(&start.data.head, start.data.purged)?;
        self.read(
            "records",
            |row| vec![&row.0, &row.1],
            |row| data.record(row),
        )
        .await?;
        self.read("events", |row| vec![&row.0], |row| data.event(row))
            .await?;
        Ok(Loaded {
            version: start.version,
            position: start.position,
            data,
        })
    }
    fn groups(&self) -> bool {
        true
    }
    async fn persist(&self, expected: &str, delta: Delta) -> Result<String> {
        let payload = serde_json::to_string(&(expected, delta)).map_err(backend)?;
        self.invoke("commit", payload).await
    }
}
