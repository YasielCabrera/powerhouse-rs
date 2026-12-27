//! An object whose store takes an archive. Nothing of the server runs until the
//! store is complete: no job, no exchange with a peer and no alarm.
use crate::{
    alarm::{Armed, Timer},
    exchange, models,
    server::{Deployment, Host, deployment, files_of, tell, thrown, watched},
};
use anyhow::{Context, Result};
use axum::{Router, body::Bytes, response::IntoResponse};
use futures::future::FutureExt;
use ph_identity::foreign_account;
use ph_rt::time::Instant;
use ph_runtime::{Runtime, SigningKeys};
use ph_store::{
    Import, MemoryStore, Moved,
    archive::{Place, Reader},
    embedded::EmbeddedStore,
};
use ph_store_object::{DurableObjectStorage, ObjectDatabase, ObjectStore};
use ph_switchboard::{
    Embedded, Parts, Services, Variables,
    archive::{Binding, Bound, Fill, Filled, GiveUp, filling},
};
use ph_sync::SyncManager;
use send_wrapper::SendWrapper;
use std::sync::{Arc, OnceLock};
use tokio::sync::Mutex;
use tower::ServiceExt;
use wasm_bindgen::prelude::*;

/// What a start writes into an empty store. A store with anything else keeps it.
const START: &[&str] = &[
    "$ph/lease",
    "attachments.compared",
    // What the code of the deployment said about itself, soon after a start.
    "extensions.descriptions",
    "extensions.plugins",
    "host.secrets.v1.check",
    "processor.checkpoint",
    "reactor.settings",
    // After a start that was interrupted.
    "runtime.boot",
    "runtime.checked",
    "runtime.definitions",
    "runtime.duties",
    "runtime.layout",
    // A move that somebody gave up.
    "runtime.moved",
    // The packages of the deployment. An uploaded one has other entries too.
    "runtime.packages",
    "runtime.segments",
    "switchboard.authorization",
    "sync.manifest",
];

/// Close the store and end the object. Its next start is a [`Restore`].
pub fn give_up(
    store: Arc<EmbeddedStore<Armed>>,
    timer: Arc<Timer>,
    host: Arc<SendWrapper<Host>>,
) -> GiveUp {
    Arc::new(move || {
        let (store, timer, host) = (store.clone(), timer.clone(), host.clone());
        async move {
            store.give_up(START).await?;
            // The end undoes what is not on the disk.
            timer.flush().await?;
            host.restart();
            Ok(())
        }
        .boxed()
    })
}

/// Takes an archive for the store of one object.
#[wasm_bindgen]
pub struct Restore {
    router: Router,
    archive: Arc<Archive>,
    /// It has the accounts of the settings, and knows no document.
    _server: (Runtime, Embedded),
}
#[wasm_bindgen]
impl Restore {
    /// The parameters are those of [`crate::Server::open`].
    pub async fn open(
        storage: DurableObjectStorage,
        settings: String,
        bindings: JsValue,
        host: Host,
    ) -> Result<Restore, JsValue> {
        let host = watched(host);
        let bindings = SendWrapper::new(bindings);
        let restore = Box::pin(open(storage, &settings, bindings, host));
        restore.await.map_err(thrown)
    }
    /// Answer one request.
    pub async fn fetch(&self, request: web_sys::Request) -> Result<web_sys::Response, JsValue> {
        let (method, began) = (request.method(), Instant::now());
        let answer = match exchange::incoming(&request) {
            Ok(request) => match self.router.clone().oneshot(request).await {
                Ok(answer) => answer,
                Err(never) => match never {},
            },
            Err(status) => status.into_response(),
        };
        tell(&method, answer.extensions().get(), answer.status(), began);
        exchange::outgoing(answer).await
    }
    /// Whether the store is complete. A [`crate::Server`] can then open it.
    pub fn ended(&self) -> bool {
        self.archive.head.get().is_some()
    }
    /// Like [`crate::Server::usage`].
    pub fn usage(&self) -> String {
        let rows = self.archive.store.sql().rows();
        let memory = core::arch::wasm32::memory_size(0) * 64 * 1024;
        serde_json::json!({
            "memory": memory,
            "read": rows.read,
            "written": rows.written,
        })
        .to_string()
    }
}

async fn open(
    storage: DurableObjectStorage,
    settings: &str,
    bindings: SendWrapper<JsValue>,
    host: Arc<SendWrapper<Host>>,
) -> Result<Restore> {
    let Deployment {
        keys: (current, next),
        account,
        mut config,
        read,
        ..
    } = deployment(settings, bindings)?;
    // It has nothing to report before its start.
    config.telemetry = None;
    config.error_reports = None;
    let empty = Arc::new(MemoryStore::default());
    let key = SigningKeys::choose(empty.as_ref(), current, next)
        .await?
        .key;
    let archive = Arc::new(Archive {
        store: EmbeddedStore::unfinished(ObjectDatabase::new(storage)),
        identity: key.did().into(),
        files: files_of(&host),
        turn: Mutex::default(),
        head: OnceLock::new(),
    });
    // The same server without any data. It decides who is an administrator.
    let models = models::of(host.quickjs(), host.packages());
    let node = config.node.clone();
    let parts = ph_runtime::Parts::with_models(empty, key, account, models, node).await?;
    let runtime = Runtime::assemble(parts).await?;
    let mut parts = Parts::new(config, &runtime);
    parts.variables = Variables::new(move |name| read(name).map(Into::into));
    let services = Services::build(parts).await?;
    Ok(Restore {
        router: filling(services.api.host.clone(), archive.clone()),
        archive,
        _server: (runtime, services),
    })
}

struct Archive {
    store: ObjectStore,
    /// The key of this server.
    identity: String,
    files: Option<String>,
    turn: Mutex<()>,
    /// Set when the store is complete.
    head: OnceLock<u64>,
}
impl Archive {
    fn at(&self, place: Option<&Place>) -> Filled {
        Filled {
            lines: place.map_or(0, Place::lines),
            digest: place.map(Place::digest).unwrap_or_default(),
            head: self.head.get().copied(),
        }
    }
    async fn place(&self) -> Result<Option<Place>> {
        let note = self.store.import_note().await?;
        let place = note.map(serde_json::from_value).transpose();
        place.context("the place in the archive is not valid")
    }
}
#[ph_rt::async_trait]
impl Fill for Archive {
    fn files(&self) -> Option<&str> {
        self.files.as_deref()
    }
    async fn filled(&self) -> Result<Filled> {
        Ok(self.at(self.place().await?.as_ref()))
    }
    async fn bound(&self) -> Result<Option<Bound>> {
        let bound = self.store.import_bound().await?;
        Ok(bound.map(serde_json::from_value).transpose()?)
    }
    async fn bind(&self, bound: Bound) -> Result<Binding> {
        let Ok(_turn) = self.turn.try_lock() else {
            return Ok(Binding::Busy);
        };
        if self.head.get().is_some() {
            return Ok(Binding::Complete);
        }
        let before = self.bound().await?;
        if let (Some(Bound::GivenUp(old)), Bound::Waits(new)) = (&before, &bound)
            && old == new
        {
            return Ok(Binding::GivenUp);
        }
        self.store
            .bind_import(&serde_json::to_value(bound)?)
            .await?;
        Ok(Binding::Bound)
    }
    async fn add(
        &self,
        id: Option<&str>,
        lines: u64,
        digest: &str,
        part: Bytes,
    ) -> Result<Option<Filled>> {
        let Ok(_turn) = self.turn.try_lock() else {
            return Ok(None);
        };
        if self.head.get().is_some() {
            return Ok(None);
        }
        let place = match lines {
            0 => None,
            _ => {
                let place = self.place().await?;
                let next = |place: &Place| (place.lines(), &*place.digest()) == (lines, digest);
                if !place.as_ref().is_some_and(next) {
                    return Ok(None);
                }
                place
            }
        };
        // It could change while the bytes came.
        let bound = self.bound().await?;
        if !Bound::admits(bound.as_ref(), id) {
            return Ok(None);
        }
        // Before the import, because something else must not delete an earlier
        // part.
        let mut reader = Reader::part(&part[..], place.clone())?;
        let mut import = match place {
            Some(_) => {
                let found = self.store.continue_import().await?;
                found.context("the place in the archive is gone")?.0
            }
            None => {
                let import = self.store.start_import().await?;
                if let Some(bound) = &bound {
                    self.store
                        .bind_import(&serde_json::to_value(bound)?)
                        .await?;
                }
                import
            }
        };
        while !reader.is_ended() {
            // Each page is a transaction, and the store lets others go on between
            // them.
            let mut page = ph_store::Export::next(&mut reader).await?;
            page.lines.retain(|line| !SyncManager::is_manifest(line));
            let place = serde_json::to_value(reader.place())?;
            import.add_noted(page.lines, place).await?;
            if let Some(head) = page.head {
                if let Some(line) = foreign_account(&self.store, &self.identity).await? {
                    import.add(vec![line]).await?;
                }
                if let Some(Bound::Waits(id)) = &bound {
                    import.add(vec![Moved::arrival(id)]).await?;
                }
                let filled = self.at(Some(&reader.place()));
                Box::new(import).finish(head).await?;
                let _ = self.head.set(head);
                return Ok(Some(Filled {
                    head: Some(head),
                    ..filled
                }));
            }
        }
        self.filled().await.map(Some)
    }
}
