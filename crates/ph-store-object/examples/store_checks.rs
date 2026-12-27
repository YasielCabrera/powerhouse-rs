//! What `tests/workerd.mjs` runs inside a Durable Object.
#![cfg(target_arch = "wasm32")]

#[path = "../../ph-store/tests/common/mod.rs"]
mod common;

use ph_reactor::{Action, Creation, DocumentKey, Reactor, Registry};
use ph_runtime::{AppKey, Config, Parts, Runtime};
use ph_store::{Commit, Store};
use ph_store_object::{DurableObjectStorage, ObjectStore, Rows};
use serde_json::json;
use std::{
    cell::Cell,
    fmt::Display,
    rc::Rc,
    sync::{Arc, Once},
};
use wasm_bindgen::prelude::*;

#[wasm_bindgen]
extern "C" {
    #[wasm_bindgen(js_namespace = console)]
    fn error(text: &str);
}
fn failed(e: impl Display) -> JsError {
    JsError::new(&format!("{e:#}"))
}
type Result<T> = std::result::Result<T, JsError>;

#[wasm_bindgen]
pub struct Checks {
    store: Arc<ObjectStore>,
    commits: Rc<Cell<u32>>,
}
impl Checks {
    fn rows(&self) -> Rows {
        self.store.sql().rows()
    }
    async fn commit(&self, fill: impl FnOnce(&mut Commit)) -> Result<()> {
        let mut batch = Commit::default();
        fill(&mut batch);
        self.store.commit(batch).await.map(drop).map_err(failed)
    }
    async fn rename_drive(&self, key: &str, name: &str) -> anyhow::Result<String> {
        let settings: Config = serde_json::from_value(json!({
            "drives": [{"slug": "projects", "documentType": "powerhouse/document-drive"}]
        }))?;
        let (store, key) = (self.store.clone(), AppKey::from_key_pair(key)?);
        let parts = Parts::in_store(store, key, None, Registry::new(), settings).await?;
        let server = Runtime::assemble(parts).await?;
        let drive = DocumentKey::main("projects");
        let before = server.client.read().require(&drive).await?;
        let action = Action::new("SET_DRIVE_NAME", json!({"name": name}));
        server.client.apply(&drive, action).await?;
        server.close().await?;
        Ok(before.state["global"]["name"].to_string())
    }
}

#[wasm_bindgen]
impl Checks {
    #[wasm_bindgen(constructor)]
    pub fn new(storage: DurableObjectStorage) -> Result<Checks> {
        static HOOK: Once = Once::new();
        HOOK.call_once(|| std::panic::set_hook(Box::new(|info| error(&info.to_string()))));
        Ok(Checks {
            store: Arc::new(ph_store_object::open(storage).map_err(failed)?),
            commits: Rc::default(),
        })
    }
    pub async fn contract(&self) -> Result<()> {
        let store = self.store.clone();
        common::contract(store.clone(), store).await.map_err(failed)
    }
    pub async fn export(&self) -> Result<()> {
        let checks = common::an_export_shows_one_moment(self.store.clone());
        checks.await.map_err(failed)
    }
    pub async fn import(&self) -> Result<()> {
        let checks = common::an_import_is_complete_or_absent(self.store.as_ref());
        checks.await.map_err(failed)
    }
    /// The complete store as text, to compare it after a restart.
    pub async fn image(&self) -> Result<String> {
        let image = self.store.export().await.map_err(failed)?;
        serde_json::to_string(&image).map_err(failed)
    }
    /// Write and read a value of 20 MB, in a record and in an event.
    pub async fn long_value(&self) -> Result<bool> {
        let long = json!(format!("x{}", "é".repeat(10_000_000)));
        let mut event = common::append("doc", "main", "global", 0);
        event.payload = long.clone();
        self.commit(|batch| {
            batch.put("values", "a", long.clone()).append(event);
        })
        .await?;
        let record = self.store.get("values", "a").await.map_err(failed)?;
        let found = self.store.feed(0, 10).await.map_err(failed)?;
        Ok(record.value.as_ref() == Some(&long) && found[0].payload == long)
    }
    /// The rows that a scan of a queue reads after many documents are done.
    pub async fn finished(&self, documents: u32) -> Result<u32> {
        let names: Vec<_> = (0..documents).map(|n| format!("document-{n:06}")).collect();
        for names in names.chunks(500) {
            self.commit(|batch| {
                for name in names {
                    batch.put("reactor.queue", name, json!({"job": name}));
                }
            })
            .await?;
            self.commit(|batch| {
                for name in names {
                    batch.delete("reactor.queue", name);
                }
            })
            .await?;
        }
        self.commit(|batch| {
            batch.put("reactor.queue", "document-005000", json!({"job": 1}));
        })
        .await?;
        let before = self.rows().read;
        let found = self.store.scan("reactor.queue", "", None, 100).await;
        if found.map_err(failed)?.len() != 1 {
            return Err(failed("the scan did not find the waiting job"));
        }
        Ok((self.rows().read - before) as u32)
    }
    /// Many writers at once. None of them waits for anything but the store.
    pub async fn crowd(&self, writers: u32, each: u32) -> Result<()> {
        let mut tasks = Vec::new();
        for writer in 0..writers {
            let (store, commits) = (self.store.clone(), self.commits.clone());
            tasks.push(ph_rt::spawn(async move {
                for n in 0..each {
                    let mut batch = Commit::default();
                    batch.put("crowd", writer.to_string(), json!(n));
                    store.commit(batch).await?;
                    commits.set(commits.get() + 1);
                }
                ph_store::Result::Ok(())
            }));
        }
        for task in tasks {
            task.await.map_err(failed)?.map_err(failed)?;
        }
        Ok(())
    }
    /// The commits of the crowd, for a reader that also uses the store.
    pub async fn commits(&self) -> Result<u32> {
        self.store.head().await.map_err(failed)?;
        Ok(self.commits.get())
    }
    /// Start a complete server on this store, rename its drive, and stop. The
    /// result is the name from before.
    pub async fn server(&self, key: String, name: String) -> Result<String> {
        self.rename_drive(&key, &name).await.map_err(failed)
    }
    /// The error of a server whose settings name a file.
    pub async fn no_files(&self, key: String) -> Result<String> {
        let settings = Config {
            packages: vec!["notes/powerhouse.json".into()],
            ..Default::default()
        };
        let key = AppKey::from_key_pair(&key).map_err(failed)?;
        let parts = Parts::in_store(self.store.clone(), key, None, Registry::new(), settings);
        let error = parts.await.err();
        Ok(error.map(|e| format!("{e:#}")).unwrap_or_default())
    }
    /// The rows that one signed edit of a document reads and writes, as JSON.
    pub async fn edit(&self, edits: u32) -> Result<String> {
        let mut registry = Registry::new();
        let model = ph_examples::sprint().map_err(failed)?;
        registry.register(model).map_err(failed)?;
        let reactor = Reactor::builder(registry).store(self.store.clone());
        let reactor = reactor.build().map_err(failed)?;
        let made = reactor.create(ph_examples::SPRINT, Creation::default());
        let made = made.await.map_err(failed)?.document().await;
        let key = made.map_err(failed)?.key();
        let mut rows = Vec::new();
        for n in 0..edits {
            let before = self.rows();
            let action = Action::new("SET_GOAL", json!({"goal": format!("Edit {n}")}));
            let done = reactor.submit(&key, vec![action]).await.map_err(failed)?;
            let done = done.readable().await.map_err(failed)?;
            done.ensure_applied().map_err(failed)?;
            let after = self.rows();
            rows.push(json!({
                "read": after.read - before.read,
                "written": after.written - before.written,
            }));
        }
        serde_json::to_string(&rows).map_err(failed)
    }
}
