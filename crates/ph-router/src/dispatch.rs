//! Choose the backend of an operation, and run it there. A write runs once: it
//! goes to another backend only after an explicit refusal before its start.
use crate::{
    Backend, DocumentKey, Error, Failure, Refused, Request, Result, Router, Value, collection,
    table::Learned,
};
use anyhow::{Context, ensure};
use async_trait::async_trait;
use futures::future::join_all;
use ph_remote::{Client, Link, Writer};
use ph_sync_graphql::Changes;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Instant,
};

/// What a route is looked up by: the document, or the drive when it is known.
#[derive(Clone, Copy)]
pub(crate) struct Aim<'a> {
    pub key: &'a DocumentKey,
    pub drive: Option<&'a DocumentKey>,
}
impl<'a> Aim<'a> {
    pub fn document(key: &'a DocumentKey) -> Self {
        Self { key, drive: None }
    }
    pub fn drive(key: &'a DocumentKey) -> Self {
        Self {
            key,
            drive: Some(key),
        }
    }
    /// What a backend must hold to serve this.
    fn probe(&self) -> &'a DocumentKey {
        self.drive.unwrap_or(self.key)
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Kind {
    /// Can run again on another backend that has the document.
    Read,
    Write,
}

/// Whether a backend holds a document.
enum Holds {
    Yes,
    No,
    /// It is down, or it gave no usable answer.
    Unknown(String),
}

/// One attempt on one backend. An operation can send several requests. After
/// the first write of the attempt, a refusal no longer means that nothing ran.
#[derive(Clone)]
pub(crate) struct Call {
    router: Router,
    pub backend: Backend,
    wrote: Arc<AtomicBool>,
}
impl Call {
    fn new(router: &Router, backend: &Backend) -> Self {
        Self {
            router: router.clone(),
            backend: backend.clone(),
            wrote: Arc::default(),
        }
    }
    pub fn client(&self) -> Client {
        Client::over(self.clone())
    }
    pub fn writer(&self) -> Writer {
        self.router.writer.on(self.client())
    }
    pub async fn send(&self, mut request: Request) -> Result<Value> {
        let mutation = request.is_mutation();
        let named = request.drive.is_some();
        if !named {
            request.drive = self.backend.drive_of(&request);
        }
        let mut result = self.backend.execute(&request).await;
        if !named
            && let Some(drive) = &request.drive
            && refusal(&result).is_some()
        {
            // Only the memory of this router said that the drive is there.
            self.backend.forget_drive(drive);
            if !mutation {
                request.drive = None;
                result = self.backend.execute(&request).await;
            }
        }
        if refusal(&result).is_some() {
            ensure!(
                !self.wrote.load(Ordering::Acquire),
                "backend {} refused a later step of a write that had started",
                self.backend.name
            );
        } else if mutation {
            self.wrote.store(true, Ordering::Release);
        }
        let answer = result?;
        self.backend.learn(&answer);
        self.router.record_jobs(&request, &answer, &self.backend);
        Ok(answer)
    }
}
#[async_trait]
impl Link for Call {
    async fn request(&self, query: &str, variables: Value, field: &str) -> Result<Value> {
        self.send(Request::new(field, query, variables)).await
    }
    async fn subscribe(&self, query: &str, variables: Value, field: &str) -> Result<Changes> {
        let request = Request::new(field, query, variables);
        self.backend.subscribe(&request).await
    }
}
/// The connection of a writer that has no backend yet.
pub(crate) struct Nowhere;
#[async_trait]
impl Link for Nowhere {
    async fn request(&self, _: &str, _: Value, _: &str) -> Result<Value> {
        anyhow::bail!("no backend selected")
    }
}
fn refusal<T>(result: &Result<T>) -> Option<&Refused> {
    result.as_ref().err()?.downcast_ref()
}

impl Router {
    fn record_jobs(&self, request: &Request, answer: &Value, backend: &Backend) {
        let mut table = self.table();
        let mut record = |job: &Value| {
            if let Some(id) = job["id"].as_str() {
                table.jobs.put(id.into(), backend.name.clone());
            }
        };
        match request.field.as_str() {
            "executeAsync" => record(answer),
            "executeBatch" => {
                let jobs = answer["jobs"].as_array().into_iter().flatten();
                jobs.for_each(|job| record(&job["job"]));
            }
            _ => {}
        }
    }
    pub(crate) fn remember(&self, key: &DocumentKey, b: &Backend, expires: Option<Instant>) {
        let previous = self.table().remember(&key.storage_key(), &b.name, expires);
        if previous.as_ref() != Some(&b.name) {
            let reason = if previous.is_some() {
                "corrected"
            } else {
                "learned"
            };
            self.notify(&key.document_id, reason);
        }
    }
    pub(crate) fn cached(&self, key: &DocumentKey) -> Option<&Backend> {
        let name = self.table().document(&key.storage_key())?;
        self.backend(&name).ok()
    }

    /// Ask one backend whether it holds this document.
    async fn holds(&self, backend: &Backend, key: &DocumentKey) -> Holds {
        let client = Call::new(self, backend).client();
        let asked = client.is_served(key, None);
        match backend.within(self.options.probe_timeout, asked).await {
            Ok(true) => Holds::Yes,
            Ok(false) => Holds::No,
            Err(error) => Holds::Unknown(format!("{error:#}")),
        }
    }
    /// The backends that hold this document, in their order, and the ones that
    /// could not tell.
    async fn holders(
        &self,
        key: &DocumentKey,
        excluded: &BTreeSet<String>,
    ) -> (Vec<&Backend>, Vec<Failure>) {
        let asked = self.backends.iter().filter(|b| !excluded.contains(&b.name));
        let answers = join_all(asked.map(|b| async move { (b, self.holds(b, key).await) })).await;
        let mut serving = vec![];
        let mut unknown = vec![];
        for (backend, answer) in answers {
            match answer {
                Holds::Yes => serving.push(backend),
                Holds::No => {}
                Holds::Unknown(reason) => unknown.push(Failure {
                    backend: backend.name.clone(),
                    reason,
                }),
            }
        }
        (serving, unknown)
    }
    /// Another backend may be the right one when an earlier one in the order
    /// did not say that it has the document. Ask again soon.
    pub(crate) fn provisional(
        &self,
        found: &Backend,
        excluded: &BTreeSet<String>,
    ) -> Option<Instant> {
        let first = self.backends.iter().find(|b| !excluded.contains(&b.name));
        let sure = first.is_some_and(|b| b.name == found.name);
        (!sure).then(|| Instant::now() + self.options.provisional_route)
    }
    /// Of several backends with the document, take the one of its drive.
    async fn choose(
        &self,
        key: &DocumentKey,
        serving: &[&Backend],
        excluded: &BTreeSet<String>,
    ) -> Option<Learned> {
        let first = *serving.first()?;
        if serving.len() > 1
            && let Some(home) = self.home(key, first).await
            && serving.iter().any(|b| b.name == home.backend)
        {
            return Some(home);
        }
        Some(Learned {
            backend: first.name.clone(),
            expires: self.provisional(first, excluded),
        })
    }
    async fn home(&self, key: &DocumentKey, asked: &Backend) -> Option<Learned> {
        let client = Call::new(self, asked).client();
        let parents = client.edges(key, true, None, "", 32);
        let page = asked.within(self.options.probe_timeout, parents).await;
        let mut edges = page.ok()?.items.into_iter();
        let child = |kind: &str| kind == ph_remote::drive::CHILD || kind == "child";
        let parent = edges.find(|e| child(&e.relationship_type));
        let drive = parent.map_or_else(|| key.document_id.clone(), |e| e.source_id);
        let collection = collection(&DocumentKey::new(&drive, &key.branch)).ok()?;
        let route = self.known(&collection, &drive, &BTreeSet::new())?;
        let expires = (route.source == "learned")
            .then(|| self.table().expiry(&collection))
            .flatten();
        Some(Learned {
            backend: route.backend,
            expires,
        })
    }

    /// Whether a backend has the document.
    pub async fn has(&self, key: &DocumentKey) -> Result<bool> {
        key.validate()?;
        let none = BTreeSet::new();
        let (serving, unknown) = self.holders(key, &none).await;
        if let Some(holder) = self.choose(key, &serving, &none).await {
            self.remember(key, self.backend(&holder.backend)?, holder.expires);
            return Ok(true);
        }
        ensure!(unknown.is_empty(), Error::Partial(unknown));
        Ok(false)
    }
    /// The backend that has the document.
    pub async fn locate(&self, key: &DocumentKey) -> Result<&Backend> {
        key.validate()?;
        self.holder(key, &BTreeSet::new())
            .await?
            .context(Error::Unavailable)
    }
    /// The backend of a document, or none when every backend denies it.
    async fn holder(
        &self,
        key: &DocumentKey,
        excluded: &BTreeSet<String>,
    ) -> Result<Option<&Backend>> {
        if let Some(b) = self.cached(key).filter(|b| !excluded.contains(&b.name)) {
            return Ok(Some(b));
        }
        let (serving, unknown) = self.holders(key, excluded).await;
        let Some(holder) = self.choose(key, &serving, excluded).await else {
            ensure!(unknown.is_empty(), Error::Partial(unknown));
            return Ok(None);
        };
        let backend = self.backend(&holder.backend)?;
        self.remember(key, backend, holder.expires);
        Ok(Some(backend))
    }
    /// Read the facts of the backends before a selection that depends on them,
    /// and again before a refusal.
    async fn placed(&self, drive: &DocumentKey, excluded: &BTreeSet<String>) -> Result<&Backend> {
        let required = self.required(&collection(drive)?, &drive.document_id);
        if !required.is_empty() && self.backends.iter().any(Backend::is_unread) {
            self.refresh_facts().await;
        }
        match self.place_without(drive, excluded) {
            Err(error)
                if matches!(
                    error.downcast_ref::<Error>(),
                    Some(Error::NoEligible { .. })
                ) =>
            {
                self.refresh_facts().await;
                self.place_without(drive, excluded)
            }
            result => result,
        }
    }
    async fn select(&self, aim: Aim<'_>, excluded: &BTreeSet<String>) -> Result<Option<&Backend>> {
        let Some(drive) = aim.drive else {
            return self.holder(aim.key, excluded).await;
        };
        let key = collection(drive)?;
        if let Some(route) = self.known(&key, &drive.document_id, excluded) {
            return Ok(Some(self.backend(&route.backend)?));
        }
        let (serving, unknown) = self.holders(drive, excluded).await;
        let Some(&backend) = serving.first() else {
            if excluded.is_empty() {
                return self.placed(drive, excluded).await.map(Some);
            }
            ensure!(unknown.is_empty(), Error::Partial(unknown));
            return Ok(None);
        };
        let expires = self.provisional(backend, excluded);
        self.table().learn(&key, &backend.name, expires);
        self.remember(drive, backend, expires);
        Ok(Some(backend))
    }

    /// Refuse a write before it is sent when the backend does not have the
    /// document and another one has it, or may have it.
    async fn check_owned(&self, backend: &Backend, key: &DocumentKey) -> Result<()> {
        if self.table().owns(&backend.name, &key.storage_key()) {
            return Ok(());
        }
        match self.holds(backend, key).await {
            Holds::Yes => {
                self.table().proven(&backend.name, &key.storage_key());
                return Ok(());
            }
            Holds::Unknown(_) => return Ok(()),
            Holds::No => {}
        }
        let (serving, unknown) = self.holders(key, &only(backend)).await;
        ensure!(
            serving.is_empty() && unknown.is_empty(),
            Refused {
                owner_hint: None,
                document: Some(key.document_id.clone()),
            }
        );
        Ok(())
    }
    /// Refuse to create an ID that another backend already holds.
    async fn check_free(&self, backend: &Backend, key: &DocumentKey) -> Result<()> {
        if let Holds::Yes = self.holds(backend, key).await {
            return Ok(());
        }
        let (serving, _) = self.holders(key, &only(backend)).await;
        if let Some(holder) = serving.first() {
            return Err(Refused {
                owner_hint: Some(holder.name.clone()),
                document: Some(key.document_id.clone()),
            }
            .into());
        }
        Ok(())
    }
    /// Refuse to create a document whose model the backend does not have.
    pub(crate) async fn check_models(&self, backend: &Backend, types: &[String]) -> Result<()> {
        if backend.lacking(types).is_empty() {
            return Ok(());
        }
        let asked = backend.refresh_facts();
        let _ = backend.within(self.options.probe_timeout, asked).await;
        let types = backend.lacking(types);
        ensure!(
            types.is_empty(),
            Error::ModelUnavailable {
                backend: backend.name.clone(),
                types,
            }
        );
        Ok(())
    }

    fn accepted(&self, aim: Aim<'_>, backend: &Backend, corrected: bool) -> Result<()> {
        self.remember(aim.key, backend, None);
        let Some(drive) = aim.drive else {
            return Ok(());
        };
        self.remember(drive, backend, None);
        let key = collection(drive)?;
        if corrected {
            self.table().correct(&key, &backend.name);
            self.notify(&key, "corrected");
        } else {
            self.table().learn(&key, &backend.name, None);
        }
        Ok(())
    }
    fn refused(&self, aim: Aim<'_>, backend: &Backend, hint: Option<&str>) -> Result<()> {
        let probe = aim.probe();
        let mut table = self.table();
        table.forget_document(&aim.key.storage_key());
        table.forget_document(&probe.storage_key());
        if let Some(drive) = aim.drive {
            table.refused_collection(&collection(drive)?, &backend.name);
        }
        drop(table);
        self.follow_hint(probe, hint);
        if let Some(drive) = aim.drive
            && let Some(owner) = hint.filter(|name| self.backend(name).is_ok())
        {
            self.table().learn(&collection(drive)?, owner, None);
        }
        Ok(())
    }
    /// Believe a refusal that names another backend of this router. The next
    /// attempt still checks that it has the document.
    fn follow_hint(&self, key: &DocumentKey, hint: Option<&str>) {
        let Some(name) = hint else { return };
        match self.backend(name) {
            Ok(owner) => self.remember(key, owner, None),
            Err(_) => self.notify(&key.document_id, "unknown owner"),
        }
    }

    /// Run an operation on the backend of its document.
    pub(crate) async fn attempt<T, Fut>(
        &self,
        aim: Aim<'_>,
        kind: Kind,
        run: impl Fn(Call) -> Fut,
    ) -> Result<T>
    where
        Fut: Future<Output = Result<T>>,
    {
        aim.key.validate()?;
        let mut excluded = BTreeSet::new();
        for _ in 0..self.options.attempts {
            let Some(backend) = self.select(aim, &excluded).await? else {
                ensure!(!excluded.is_empty(), Error::Unavailable);
                break;
            };
            if excluded.contains(&backend.name) {
                break;
            }
            let result = async {
                if kind == Kind::Write {
                    self.check_owned(backend, aim.probe()).await?;
                }
                run(Call::new(self, backend)).await
            };
            let error = match Box::pin(result).await {
                Ok(value) => {
                    self.accepted(aim, backend, !excluded.is_empty())?;
                    return Ok(value);
                }
                Err(error) => error,
            };
            let Some(refusal) = error.downcast_ref::<Refused>() else {
                return match kind {
                    Kind::Write => Err(error),
                    Kind::Read => self.recover(aim, backend, run, error).await,
                };
            };
            self.refused(aim, backend, refusal.owner_hint.as_deref())?;
            excluded.insert(backend.name.clone());
        }
        Err(Error::MisrouteUnresolved(aim.key.document_id.clone()).into())
    }
    /// Try a failed read once on another backend that has the document. The
    /// routes stay as they are.
    async fn recover<T, Fut>(
        &self,
        aim: Aim<'_>,
        failed: &Backend,
        run: impl Fn(Call) -> Fut,
        error: anyhow::Error,
    ) -> Result<T>
    where
        Fut: Future<Output = Result<T>>,
    {
        let (serving, _) = self.holders(aim.probe(), &only(failed)).await;
        let Some(other) = serving.first() else {
            return Err(error);
        };
        let second = Box::pin(run(Call::new(self, other))).await;
        second.map_err(|_| error)
    }

    /// Run one write that names several documents. All of the existing ones
    /// must be on one backend, and no other backend may hold a new one.
    /// `verify` asks the backends also about routes that the table knows.
    pub(crate) async fn attempt_all<T, Fut>(
        &self,
        existing: &[DocumentKey],
        created: &[DocumentKey],
        verify: bool,
        run: impl Fn(Call) -> Fut,
    ) -> Result<T>
    where
        Fut: Future<Output = Result<T>>,
    {
        let mut existing = distinct(existing);
        let mut created = distinct(created);
        for key in existing.iter().chain(&created) {
            key.validate()?;
        }
        existing.retain(|key| !created.contains(key));
        let mut refused: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
        let mut last = None;
        for _ in 0..self.options.attempts {
            let backend = self
                .select_all(&existing, &created, verify, &refused)
                .await?;
            let already = |names: &BTreeSet<String>| names.contains(&backend.name);
            if refused.values().any(already) {
                break;
            }
            let result = async {
                for key in &existing {
                    self.check_owned(backend, key).await?;
                }
                for key in &created {
                    self.check_free(backend, key).await?;
                }
                run(Call::new(self, backend)).await
            };
            let error = match Box::pin(result).await {
                Ok(value) => {
                    for key in existing.iter().chain(&created) {
                        self.remember(key, backend, None);
                    }
                    return Ok(value);
                }
                Err(error) => error,
            };
            let Some(refusal) = error.downcast_ref::<Refused>() else {
                return Err(error);
            };
            let named = refusal.document.as_deref();
            let all = existing.iter().chain(&created);
            let named = all.clone().find(|key| Some(&*key.document_id) == named);
            let named = named.cloned();
            for key in all {
                if named.as_ref().is_none_or(|one| one == key) {
                    let names = refused.entry(key.storage_key()).or_default();
                    names.insert(backend.name.clone());
                }
                self.table().forget_document(&key.storage_key());
            }
            if let Some(key) = named {
                let hint = refusal.owner_hint.as_deref();
                self.follow_hint(&key, hint);
                // Its holder decides about an ID that exists already.
                if hint.is_some_and(|name| self.backend(name).is_ok()) && created.contains(&key) {
                    created.retain(|other| *other != key);
                    existing.push(key);
                }
            }
            last = Some(error);
        }
        let first = existing.first().or(created.first());
        let id = first.map(|key| key.document_id.clone()).unwrap_or_default();
        let unresolved = Error::MisrouteUnresolved(id);
        Err(match last {
            Some(error) => error.context(unresolved),
            None => unresolved.into(),
        })
    }
    async fn select_all(
        &self,
        existing: &[DocumentKey],
        created: &[DocumentKey],
        verify: bool,
        refused: &BTreeMap<String, BTreeSet<String>>,
    ) -> Result<&Backend> {
        let none = BTreeSet::new();
        let excluded = |key: &DocumentKey| refused.get(&key.storage_key()).unwrap_or(&none);
        if existing.is_empty() {
            let first = created.first().context("empty batch")?;
            // Only an ID with a dot cannot name a collection.
            return match collection(first) {
                Ok(_) => self.placed(first, excluded(first)).await,
                Err(_) => Ok(self.home_of_new()),
            };
        }
        let mut found = vec![];
        for key in existing {
            let cached = self.cached(key).is_some();
            let holder = self.holder(key, excluded(key)).await?;
            found.push((key, cached, holder.context(Error::Unavailable)?));
        }
        let split = |found: &[(&DocumentKey, bool, &Backend)]| {
            found.iter().any(|(_, _, b)| b.name != found[0].2.name)
        };
        if verify || split(&found) {
            // An old route is no evidence of documents on two backends.
            for (key, cached, backend) in &mut found {
                if *cached {
                    *backend = self.verified(key, backend, excluded(key)).await?;
                }
            }
        }
        ensure!(!split(&found), Error::CrossBackendBatch);
        Ok(found[0].2)
    }
    async fn verified<'s>(
        &'s self,
        key: &DocumentKey,
        cached: &'s Backend,
        excluded: &BTreeSet<String>,
    ) -> Result<&'s Backend> {
        let (serving, _) = self.holders(key, excluded).await;
        if serving.is_empty() || serving.iter().any(|b| b.name == cached.name) {
            return Ok(cached);
        }
        self.table().forget_document(&key.storage_key());
        let chosen = self.choose(key, &serving, excluded).await;
        let chosen = chosen.context(Error::Unavailable)?;
        let backend = self.backend(&chosen.backend)?;
        self.remember(key, backend, chosen.expires);
        Ok(backend)
    }
    /// Where a document goes that has neither an ID nor a parent yet.
    pub(crate) fn home_of_new(&self) -> &Backend {
        let default = self.options.default_backend.as_deref();
        let default = default.and_then(|name| self.backend(name).ok());
        default.unwrap_or_else(|| self.primary())
    }
    /// Send one operation to a backend that the caller chose.
    pub(crate) fn call(&self, backend: &Backend) -> Call {
        Call::new(self, backend)
    }
    /// Refuse a new file that another backend already holds.
    pub(crate) async fn check_beside(&self, backend: &Backend, key: &DocumentKey) -> Result<()> {
        let result = self.check_free(backend, key).await;
        ensure!(refusal(&result).is_none(), Error::CrossBackendBatch);
        result
    }

    /// Send a request of your own to the backend of a document. A mutation is
    /// sent again only after an explicit refusal before its execution. A
    /// timeout, transport error or GraphQL error is propagated.
    pub async fn dispatch(
        &self,
        key: &DocumentKey,
        drive: Option<&DocumentKey>,
        mut request: Request,
    ) -> Result<Value> {
        if let Some(drive) = drive {
            request.drive = Some(drive.document_id.clone());
        }
        let kind = if request.is_mutation() {
            Kind::Write
        } else {
            Kind::Read
        };
        let request = &request;
        let send = |call: Call| async move { call.send(request.clone()).await };
        self.attempt(Aim { key, drive }, kind, send).await
    }
}
fn only(backend: &Backend) -> BTreeSet<String> {
    BTreeSet::from([backend.name.clone()])
}
fn distinct(keys: &[DocumentKey]) -> Vec<DocumentKey> {
    let mut seen = BTreeSet::new();
    let first = keys.iter().filter(|key| seen.insert(key.storage_key()));
    first.cloned().collect()
}
