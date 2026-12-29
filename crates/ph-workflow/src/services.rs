//! What a running step or trigger hook may ask of its host. Native actions
//! use it directly, and piece code reaches the same methods over the bridge.
use crate::{
    Engine, Result, Run, StepRecord, Value, WaitKind, async_trait, digest, erasure::ERASED, json,
    redact::Known,
};
use anyhow::{Context, bail, ensure};
use ph_extensions::PieceHost;
use ph_store::Commit;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Mutex,
};

pub(crate) const VALUES: &str = "workflow.piece.values";
const FILES: &str = "workflow.piece.files";
/// The documents that a run has data of. `null` stands for unknown ones.
pub(crate) const DOCUMENTS: &str = "workflow.run.documents";
pub(crate) const UNKNOWN: &str = "unknown";
const KEY_LENGTH: usize = 128;
/// Never resolvable. Calls between workflows stay inside the host.
pub(crate) const HOST_ORIGIN: &str = "http://reactor.invalid";

pub struct File {
    pub name: String,
    pub mime_type: String,
    pub data: Vec<u8>,
}
/// Where files written by a step are kept. A host with an attachment service
/// provides one. Without it a small file travels inline as a data URI.
#[async_trait]
pub trait Files: Send + Sync + 'static {
    async fn write(&self, file: File) -> Result<String>;
    async fn read(&self, reference: &str) -> Result<File>;
}

/// Values set by a poll are committed with the items it found, so a failed
/// poll can't move the piece's cursor past items that never became runs.
pub(crate) type Pending = Mutex<BTreeMap<String, Option<Value>>>;
pub struct Services<'a> {
    pub(crate) engine: &'a Engine,
    pub(crate) flow: &'a str,
    /// Tests keep their own values and never move a live cursor.
    pub(crate) sandbox: Option<&'a str>,
    pub(crate) step: Option<(&'a Run, &'a StepRecord)>,
    pub(crate) pending: Option<Pending>,
    pub(crate) secret: Option<&'a crate::Secret>,
    /// What must not show in the history.
    pub(crate) known: Known,
    /// Goes to the request that the run holds, once it pauses.
    pub(crate) answer: Mutex<Option<crate::RunResponse>>,
    pub(crate) access: Option<&'a crate::pieces::Access>,
    pub(crate) connection: Option<&'a str>,
    /// Whom a piece of a workflow document acts for. None is the publisher of
    /// the current version.
    pub(crate) person: Option<ph_sdk::Subject>,
    /// Already recorded for this step.
    pub(crate) handed: Mutex<BTreeSet<String>>,
}
/// What the options of a block may use while somebody edits a workflow
/// document. Everything has the access of this person.
pub struct Editing<'a> {
    pub(crate) engine: &'a Engine,
    pub(crate) person: &'a ph_sdk::Subject,
    /// The Reactor connection of the block.
    pub(crate) connection: Option<&'a str>,
    /// The document, if this person can read it.
    pub(crate) flow: Option<&'a str>,
}
#[async_trait]
impl PieceHost for Editing<'_> {
    async fn call(&self, method: &str, a: Value) -> Result<Value> {
        ensure!(method == "flows", "{method} needs a workflow run");
        let flow = self.flow.context("this workflow is not available")?;
        let person = Some(self.person);
        self.engine.callable_flows(flow, person, &a).await
    }
}
fn partition(flow: &str, sandbox: Option<&str>, project: bool) -> Result<String> {
    Ok(match (sandbox, project) {
        (Some(id), project) => format!("test/{}/{project}/", digest(&(flow, id))?),
        (None, true) => "project/".into(),
        (None, false) => format!("flow/{}/", digest(&flow)?),
    })
}
impl Engine {
    /// Drop a workflow's values. Called when its trigger is replaced and when
    /// a test has finished.
    pub(crate) async fn clear_values(&self, flow: &str, sandbox: Option<&str>) -> Result<()> {
        let prefixes = match sandbox {
            Some(_) => vec![
                partition(flow, sandbox, false)?,
                partition(flow, sandbox, true)?,
            ],
            None => vec![partition(flow, None, false)?],
        };
        for prefix in prefixes {
            self.clear(VALUES, &prefix).await?;
        }
        Ok(())
    }
    pub(crate) async fn clear(&self, namespace: &str, prefix: &str) -> Result<()> {
        loop {
            let rows = self.store.scan(namespace, prefix, None, 256).await?;
            if rows.is_empty() {
                return Ok(());
            }
            let mut batch = Commit::default();
            for row in rows {
                batch.delete(namespace, row.key);
            }
            self.store.commit(batch).await?;
        }
    }
    /// What is kept next to the record of a run.
    pub(crate) async fn clear_run(&self, run: &str) -> Result<()> {
        self.clear(FILES, &format!("{run}/")).await?;
        let mut batch = Commit::default();
        self.remove_links(run, &mut batch).await?;
        if !batch.changes.is_empty() {
            self.store.commit(batch).await?;
        }
        self.forget_values(&format!("{run}/")).await?;
        self.clear(DOCUMENTS, &format!("{run}/")).await
    }
    /// The documents that a run has data of. `None` if nobody knows them all.
    pub(crate) async fn documents_of(&self, run: &Run) -> Result<Option<BTreeSet<String>>> {
        if !run.documents_recorded {
            return Ok(None);
        }
        let prefix = format!("{}/", run.id);
        let mut found = BTreeSet::new();
        if !run.fired_from_outside() {
            found.extend(crate::events::documents(&run.trigger));
        }
        let mut after = None;
        loop {
            let after_key = after.as_deref();
            let rows = self.store.scan(DOCUMENTS, &prefix, after_key, 256).await?;
            let last = rows.len() < 256;
            after = rows.last().map(|row| row.key.clone());
            for row in rows {
                let Value::String(id) = row.value else {
                    return Ok(None);
                };
                found.insert(id);
            }
            if last {
                return Ok(Some(found));
            }
        }
    }
    pub(crate) fn note_documents(
        batch: &mut Commit,
        run: &str,
        documents: Option<&BTreeSet<String>>,
    ) -> Result<()> {
        let Some(documents) = documents else {
            batch.put(DOCUMENTS, format!("{run}/{UNKNOWN}"), Value::Null);
            return Ok(());
        };
        for id in documents {
            batch.put(DOCUMENTS, format!("{run}/{}", digest(id)?), json!(id));
        }
        Ok(())
    }
    /// The first run passes data on to the second one.
    pub(crate) async fn share_documents(&self, from: &Run, to: &str) -> Result<()> {
        let documents = self.documents_of(from).await?;
        let mut batch = Commit::default();
        Self::note_documents(&mut batch, to, documents.as_ref())?;
        if !batch.changes.is_empty() {
            self.store.commit(batch).await?;
        }
        // A purge deletes the record of the documents with the first run.
        ensure!(self.contains_run(&from.id).await?, ERASED);
        Ok(())
    }
    /// A value that a step or trigger of this workflow stored.
    pub async fn stored_value(&self, flow: &str, key: &str) -> Result<Option<Value>> {
        let key = self.value_key(flow, key)?;
        Ok(self.store.get(VALUES, &key).await?.value)
    }
    /// A value that all workflows share.
    pub async fn shared_value(&self, key: &str) -> Result<Option<Value>> {
        let key = partition("", None, true)? + &digest(&key)?;
        Ok(self.store.get(VALUES, &key).await?.value)
    }
    /// What the running step of a run last reported.
    pub fn step_progress(&self, run: &str) -> Option<Value> {
        let progress = self.progress.lock().unwrap_or_else(|e| e.into_inner());
        progress.get(run).map(|(_, value)| value.clone())
    }
    pub(crate) fn value_key(&self, flow: &str, key: &str) -> Result<String> {
        Ok(partition(flow, None, false)? + &digest(&key)?)
    }
}
/// The key in which the polling helper of Activepieces keeps the date of the
/// newest item.
pub(crate) const POSITION: &str = "lastPoll";
/// The clock of a provider can be ahead, but not by more than a day.
const MAX_AHEAD_MS: u64 = 24 * 60 * 60_000;

pub(crate) fn is_position(key: &str) -> bool {
    let name = key.strip_suffix(POSITION);
    name.is_some_and(|before| before.is_empty() || before.ends_with('/'))
}
pub(crate) fn plausible(value: &Value, now: u64) -> bool {
    let limit = now.saturating_add(MAX_AHEAD_MS) as f64;
    value.as_f64().is_some_and(|at| at > 0.0 && at <= limit)
}
/// A position after which no item can come, or that no poll can go on from. A
/// date that nobody can read arrives as null.
pub(crate) fn is_lost(value: &Value, now: u64) -> bool {
    (value.is_null() || value.is_number()) && !plausible(value, now)
}
/// Whether a value can take the place of another one as the position of a
/// trigger. As in TypeScript, a piece can keep a text or an object there.
pub(crate) fn accepts_position(kept: Option<&Value>, new: &Value, now: u64) -> bool {
    let foreign = !new.is_null() && !new.is_number();
    plausible(new, now) || foreign && !kept.is_some_and(|kept| plausible(kept, now))
}

impl Services<'_> {
    fn address(&self, key: &str, project: bool) -> Result<String> {
        Ok(partition(self.flow, self.sandbox, project)? + &digest(&key)?)
    }
    /// Whether this server has an address to put in a resume link.
    pub fn has_public_links(&self) -> bool {
        self.step.is_some_and(|(run, _)| run.test_step.is_none())
            && self.engine.public_url.is_some()
    }
    pub(crate) fn resume_url(&self, token: &str) -> Result<String> {
        let (_, step) = self.step.context("only a workflow step can wait")?;
        let base = if step.piece_name == crate::SUBFLOWS {
            format!("{HOST_ORIGIN}/v1/waitpoints")
        } else {
            let base = self.engine.public_url.as_ref();
            format!(
                "{}/workflows/waitpoints",
                base.context("Resume URLs need the server's public URL")?
            )
        };
        Ok(format!("{base}/{token}"))
    }
    /// `project` values are shared by every workflow on this server. Others
    /// belong to one workflow.
    pub async fn value(&self, key: &str, project: bool) -> Result<Option<Value>> {
        let address = self.address(key, project)?;
        if let Some(pending) = &self.pending
            && let Some(value) = pending
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .get(&address)
        {
            return Ok(value.clone());
        }
        Ok(self.engine.store.get(VALUES, &address).await?.value)
    }
    pub async fn set_value(&self, key: &str, project: bool, value: Option<Value>) -> Result<()> {
        ensure!(
            value.is_none() || key.chars().count() <= KEY_LENGTH,
            "store keys are at most {KEY_LENGTH} characters"
        );
        if let Some(value) = &value {
            ensure!(
                serde_json::to_vec(value)?.len() <= self.engine.limits.output_bytes,
                "stored value is too large"
            );
        }
        let mut value = value;
        if let Some(new) = &value
            && is_position(key)
        {
            let now = self.engine.store.now_ms().await?;
            let kept = self.value(key, project).await?;
            if !accepts_position(kept.as_ref(), new, now) {
                let kept = kept.filter(|kept| plausible(kept, now));
                tracing::warn!(
                    workflow = self.flow,
                    key,
                    refused = %new,
                    kept = ?kept.as_ref().map(ToString::to_string),
                    "a trigger tried to store a position that makes no sense"
                );
                value = kept;
            }
        }
        let address = self.address(key, project)?;
        if let Some(pending) = &self.pending {
            pending
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .insert(address, value);
            return Ok(());
        }
        let mut batch = Commit::default();
        match value {
            Some(value) => batch.put(VALUES, address, value),
            None => batch.delete(VALUES, address),
        };
        self.engine.store.commit(batch).await?;
        Ok(())
    }
    async fn write_file(&self, file: File) -> Result<String> {
        use base64::{Engine as _, engine::general_purpose::STANDARD};
        ensure!(
            file.data.len() <= self.engine.limits.file_bytes,
            "file is larger than {} bytes",
            self.engine.limits.file_bytes
        );
        let (Some(files), Some((run, _))) = (&self.engine.files, self.step) else {
            return Ok(format!(
                "data:{};name={};base64,{}",
                file.mime_type,
                oauth2::url::form_urlencoded::byte_serialize(file.name.as_bytes())
                    .collect::<String>(),
                STANDARD.encode(file.data)
            ));
        };
        let reference = files.write(file).await?;
        let mut batch = Commit::default();
        batch.put(
            FILES,
            format!("{}/{}", run.id, digest(&reference)?),
            json!(true),
        );
        self.engine.store.commit(batch).await?;
        Ok(reference)
    }
    /// A run reads what its own steps wrote, including steps a rerun carried
    /// over. Any other reference needs a document this run was handed, and the
    /// workflow's own permission to read it.
    async fn read_file(&self, reference: &str) -> Result<File> {
        let (run, _) = self.step.context("a trigger can't read attachments")?;
        let mut owner = Some(run.id.clone());
        for _ in 0..16 {
            let Some(id) = owner else { break };
            let key = format!("{id}/{}", digest(&reference)?);
            if self.engine.store.get(FILES, &key).await?.value.is_some() {
                let files = self.engine.files.as_ref().context("no attachment store")?;
                return files.read(reference).await;
            }
            owner = match self.engine.contains_run(&id).await? {
                true => self.engine.state(&id).await?.previous,
                false => None,
            };
        }
        if let Some(access) = self.access
            && let Ok((ctx, _)) = access
                .authorize(self.flow, self.person.as_ref(), false, self.connection)
                .await
        {
            for document in documents(run) {
                let input = json!({"ref":reference,"documentId":document});
                let Ok(header) = ctx
                    .resource("attachments", "stat", input.clone(), false)
                    .await
                else {
                    continue;
                };
                self.handed([document].into()).await?;
                return self.download(&ctx, input, &header).await;
            }
        }
        bail!("this run may not read {reference}")
    }
    async fn download(
        &self,
        ctx: &ph_api::RequestContext,
        mut input: Value,
        header: &Value,
    ) -> Result<File> {
        use base64::{Engine as _, engine::general_purpose::STANDARD};
        let size = header["sizeBytes"].as_u64().context("unknown file size")?;
        ensure!(
            size <= self.engine.limits.file_bytes as u64,
            "file is larger than {} bytes",
            self.engine.limits.file_bytes
        );
        let mut data = Vec::with_capacity(size as usize);
        while (data.len() as u64) < size {
            input["offset"] = json!(data.len());
            let chunk = ctx
                .resource("attachments", "download", input.clone(), false)
                .await?;
            let chunk = STANDARD.decode(chunk.as_str().context("invalid file data")?)?;
            ensure!(!chunk.is_empty(), "file ended early");
            data.extend(chunk);
        }
        Ok(File {
            name: header["fileName"].as_str().unwrap_or("file").into(),
            mime_type: header["mimeType"]
                .as_str()
                .unwrap_or("application/octet-stream")
                .into(),
            data,
        })
    }
}
/// Add the documents that a value names, up to a limit.
pub(crate) fn find_documents(value: &Value, found: &mut Vec<String>) {
    if found.len() >= 64 {
        return;
    }
    match value {
        Value::Object(map) => {
            for (key, value) in map {
                match value.as_str() {
                    Some(id) if key == "documentId" => found.push(id.into()),
                    None if key == "header" => {
                        found.extend(value["id"].as_str().map(str::to_owned))
                    }
                    _ => find_documents(value, found),
                }
            }
        }
        Value::Array(items) => items.iter().for_each(|item| find_documents(item, found)),
        _ => {}
    }
}
/// Documents named by the run's trigger and by the output of its steps.
fn documents(run: &Run) -> Vec<String> {
    let mut found = vec![];
    find_documents(&run.trigger, &mut found);
    found.extend_from_slice(run.steps.documents());
    for step in &run.steps {
        find_documents(&step.output, &mut found);
    }
    found.sort();
    found.dedup();
    found
}
#[async_trait]
impl PieceHost for Services<'_> {
    async fn call(&self, method: &str, mut a: Value) -> Result<Value> {
        use base64::{Engine as _, engine::general_purpose::STANDARD};
        let text = |name: &str| {
            a[name]
                .as_str()
                .with_context(|| format!("missing {name}"))
                .map(str::to_owned)
        };
        let project = a["scope"] == "PROJECT";
        Ok(match method {
            "store.get" => self
                .value(&text("key")?, project)
                .await?
                .unwrap_or(Value::Null),
            "store.put" => {
                let key = text("key")?;
                self.set_value(&key, project, Some(a["value"].take()))
                    .await?;
                Value::Null
            }
            "store.delete" => {
                self.set_value(&text("key")?, project, None).await?;
                Value::Null
            }
            "file.write" => json!(
                self.write_file(File {
                    name: text("fileName")?,
                    mime_type: text("mimeType")?,
                    data: STANDARD.decode(text("data")?)?,
                })
                .await?
            ),
            "file.read" => {
                let file = self.read_file(&text("ref")?).await?;
                json!({"fileName":file.name,"mimeType":file.mime_type,"data":STANDARD.encode(file.data)})
            }
            "waitpoint.create" => {
                let created = self
                    .create_waitpoint(crate::WaitRequest {
                        kind: if a["type"] == "DELAY" {
                            WaitKind::Delay
                        } else {
                            WaitKind::Webhook
                        },
                        resume_at: a["resumeAt"].as_f64().map(|n| n.max(0.) as u64),
                        expires_at: None,
                        response: serde_json::from_value(a["response"].take())?,
                        token: a["token"].as_str().map(str::to_owned),
                    })
                    .await?;
                json!({"id":created.id,"url":created.url})
            }
            "progress" => {
                let (run, step) = self.step.context("no step is running")?;
                let value = self.known.value(&a["value"].take());
                ensure!(
                    serde_json::to_vec(&value)?.len() <= self.engine.limits.output_bytes,
                    "progress update is too large"
                );
                self.engine
                    .progress
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .insert(run.id.clone(), (step.path.clone(), value));
                Value::Null
            }
            "flows" => {
                let person = self.person.as_ref();
                self.engine.callable_flows(self.flow, person, &a).await?
            }
            "request" => self.engine.host_request(self, &a).await?,
            _ => bail!("unknown workflow service {method}"),
        })
    }
    async fn handed(&self, documents: BTreeSet<String>) -> Result<()> {
        let Some((run, _)) = self.step else {
            let mut handed = self.handed.lock().unwrap_or_else(|e| e.into_inner());
            handed.extend(documents);
            return Ok(());
        };
        let known = self
            .handed
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        let new = &documents - &known;
        if new.is_empty() {
            return Ok(());
        }
        let mut batch = Commit::default();
        Engine::note_documents(&mut batch, &run.id, Some(&new))?;
        self.engine.store.commit(batch).await?;
        for document in &new {
            // The purge can have looked at this run before.
            ensure!(
                !self.engine.store.is_purged(document).await?,
                "document {document} was erased"
            );
        }
        self.handed
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .extend(new);
        Ok(())
    }
}
