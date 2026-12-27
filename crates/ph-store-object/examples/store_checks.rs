//! What `tests/workerd.mjs` runs inside a Durable Object.
#![cfg(target_arch = "wasm32")]

#[path = "../../ph-store/tests/common/mod.rs"]
mod common;

use ph_reactor::{Action, Creation, DocumentKey, Reactor, Registry};
use ph_runtime::{AppKey, Config, Parts, Runtime};
use ph_store::{
    Append, Commit, Store, Stream,
    segments::{Files, Segments},
};
use ph_store_object::{DurableObjectStorage, ObjectStore, Rows};
use serde_json::json;
use std::{
    cell::{Cell, RefCell},
    collections::BTreeMap,
    fmt::Display,
    ops::Range,
    rc::Rc,
    sync::{Arc, Mutex, Once},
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

/// An operation as large as a signed edit, whose signature nobody can compress.
fn signed(n: u32, documents: u32) -> Append {
    let mut seed = u64::from(n) + 1;
    let mut random = |count: usize| {
        let next = std::iter::repeat_with(|| {
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
            format!("{:08x}", seed >> 32)
        });
        next.take(count).collect::<String>()
    };
    Append {
        stream: Stream::new(format!("document-{}", n % documents), "main", "global"),
        index: u64::from(n / documents),
        operation_id: random(5),
        payload: json!({
            "action": {
                "id": random(4), "type": "SET_GOAL", "scope": "global",
                "timestampUtcMs": "2026-12-01T10:00:00.000Z",
                "input": {"goal": format!("The goal number {n} of this document")},
                "context": {"signer": {
                    "user": {"address": "0x0000000000000000000000000000000000000000", "chainId": 1},
                    "app": {"name": "Connect", "key": "did:key:zDnaeexampleexampleexampleexampleexample"},
                    "signatures": [["1796119200", "did:key:zDnaeexample", random(8), random(8), random(32)]],
                }},
            },
            "index": n / documents, "skip": 0, "hash": random(5),
            "timestampUtcMs": "2026-12-01T10:00:00.000Z",
        }),
        source_peer: None,
    }
}
/// A bucket in memory.
#[derive(Default)]
struct Folder(Mutex<BTreeMap<String, Vec<u8>>>);
#[async_trait::async_trait]
impl Files for Folder {
    async fn write(&self, name: &str, bytes: Vec<u8>) -> ph_store::Result<()> {
        self.0.lock().unwrap().insert(name.into(), bytes);
        Ok(())
    }
    async fn read(&self, name: &str, part: Range<u64>) -> ph_store::Result<Option<Vec<u8>>> {
        let files = self.0.lock().unwrap();
        let part = part.start as usize..part.end as usize;
        Ok(files.get(name).map(|file| file[part].to_vec()))
    }
    async fn remove(&self, name: &str) -> ph_store::Result<()> {
        self.0.lock().unwrap().remove(name);
        Ok(())
    }
    async fn list(&self, prefix: &str) -> ph_store::Result<Vec<String>> {
        let files = self.0.lock().unwrap();
        let names = files.keys().filter(|name| name.starts_with(prefix));
        Ok(names.cloned().collect())
    }
}

#[wasm_bindgen]
pub struct Checks {
    storage: JsValue,
    store: Arc<ObjectStore>,
    commits: Rc<Cell<u32>>,
    /// The store with segments.
    moved: RefCell<Option<Arc<ObjectStore>>>,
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
            storage: storage.clone(),
            store: Arc::new(ph_store_object::open(storage).map_err(failed)?),
            commits: Rc::default(),
            moved: RefCell::default(),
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
    /// Write so many operations, move nine of ten into segments, and tell how
    /// large the database was before and after, as JSON.
    pub async fn shrink(&self, operations: u32, documents: u32) -> Result<String> {
        const EACH: u32 = 500;
        let store = self.store.clone();
        for from in (0..operations).step_by(EACH as usize) {
            let fill = |batch: &mut Commit| {
                for n in from..from + EACH {
                    batch.append(signed(n, documents));
                }
            };
            self.commit(fill).await?;
        }
        let full = store.sql().size();
        let files = Arc::new(Folder::default());
        let store = ph_store_object::open(self.storage.clone().unchecked_into());
        let store = store.map_err(failed)?.with_files(files.clone());
        let (before, mut moved) = (store.sql().rows(), 0);
        let through = u64::from(operations / 10 * 9);
        for document in 0..documents {
            let id = format!("document-{document}");
            loop {
                match store.move_out(&id, "main", through, 1).await {
                    Ok(0) => break,
                    Ok(count) => moved += count,
                    Err(error) => return Err(failed(error)),
                }
            }
        }
        let rows = store.sql().rows();
        let sizes = files.0.lock().map_err(failed)?;
        let sizes: Vec<_> = sizes.values().map(Vec::len).collect();
        let found = json!({
            "moved": moved,
            "before": full,
            "after": store.sql().size(),
            "files": sizes.len(),
            "bytes": sizes.iter().sum::<usize>(),
            "read": rows.read - before.read,
            "written": rows.written - before.written,
        });
        self.moved.replace(Some(Arc::new(store)));
        Ok(found.to_string())
    }
    /// Read the whole log after [`Checks::shrink`], and count its operations.
    pub async fn backup(&self) -> Result<u32> {
        let store = self.moved.borrow().clone();
        let store = store.ok_or_else(|| failed("nothing moved"))?;
        let mut export = store.begin_export().await.map_err(failed)?;
        let mut count = 0;
        loop {
            let page = export.next().await.map_err(failed)?;
            count += page.lines.len() as u32;
            if page.head.is_some() {
                return Ok(count);
            }
        }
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
