//! Waitpoints a step creates while it runs, and the public links that resume
//! them. A link can be used before its step has paused, so a delivery that
//! comes early is kept and applied when the run starts waiting.
use crate::{
    Engine, Result, Run, Services, Status, StepStatus, Value, WaitKind, digest,
    duty::Outcome,
    erasure::ERASED,
    json,
    redact::{Known, is_marked},
    sealed::{Given, texts, withhold_all},
};
use anyhow::{Context, bail, ensure};
use ph_store::Commit;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

pub(crate) const LINKS: &str = "workflow.links";
const LINKS_PAGE: u32 = 1024;
const TOKENS: &str = "workflow.links.tokens";
/// Failures of called workflows still to be reported to their callers.
pub(crate) const CALLBACKS: &str = "workflow.callbacks";

/// What a run answers the HTTP request it holds with.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct RunResponse {
    pub status: Option<u16>,
    #[serde(deserialize_with = "headers")]
    pub headers: BTreeMap<String, String>,
    pub body: Value,
}
fn headers<'de, D: serde::Deserializer<'de>>(
    input: D,
) -> std::result::Result<BTreeMap<String, String>, D::Error> {
    let map = Option::<BTreeMap<String, Value>>::deserialize(input)?.unwrap_or_default();
    Ok(map
        .into_iter()
        .filter_map(|(name, value)| {
            let text = match value {
                Value::String(text) => text,
                Value::Number(n) => n.to_string(),
                _ => return None,
            };
            Some((name.to_ascii_lowercase(), text))
        })
        .collect())
}

pub struct WaitRequest {
    pub kind: WaitKind,
    pub resume_at: Option<u64>,
    pub expires_at: Option<u64>,
    /// Sent to the request the run holds once it pauses.
    pub response: Option<RunResponse>,
    pub token: Option<String>,
}
pub struct CreatedWaitpoint {
    pub id: String,
    pub url: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
enum LinkState {
    Open,
    /// Used, possibly before its run was ready for it.
    Consumed,
    Closed,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Link {
    pub run: String,
    pub waitpoint: String,
    pub path: String,
    leg: u32,
    pub kind: WaitKind,
    pub resume_at: Option<u64>,
    pub expires_at: Option<u64>,
    pub response: Option<RunResponse>,
    /// Only digests are kept. A copy of the store can't resume a run.
    tokens: Vec<String>,
    state: LinkState,
    /// Without its secrets. `kept` names the row that has them.
    early: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    kept: Option<String>,
}
pub(crate) struct StoredLink {
    pub key: String,
    pub revision: u64,
    pub link: Link,
}
#[derive(Debug)]
pub enum Answer {
    /// `leg` is the part of the run that this delivery starts.
    Resumed {
        run: Box<Run>,
        leg: u32,
    },
    /// Somebody already used this link.
    Already,
    /// The run ended, or the link expired.
    Gone,
    Unknown,
}
fn token_key(token: &str) -> String {
    hex::encode(Sha256::digest(token.as_bytes()))
}
pub(crate) fn random_token() -> String {
    use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
    let mut bytes = [0; 32];
    bytes[..16].copy_from_slice(uuid::Uuid::new_v4().as_bytes());
    bytes[16..].copy_from_slice(uuid::Uuid::new_v4().as_bytes());
    // Two v4 identifiers carry 244 random bits from the system generator.
    URL_SAFE_NO_PAD.encode(Sha256::digest(bytes))
}

impl Link {
    pub fn usable(&self) -> bool {
        self.state != LinkState::Closed
    }
    pub fn used(&self) -> bool {
        self.state == LinkState::Consumed || self.early.is_some()
    }
    /// The run may go on with this delivery: it waits for this link, or the
    /// step that sent the link has finished successfully.
    fn resumes(&self, run: &Run) -> bool {
        run.waiting
            .as_ref()
            .is_some_and(|w| w.waitpoint_id == self.waitpoint)
            || run
                .steps
                .iter()
                .any(|s| s.path == self.path && s.status == StepStatus::Succeeded)
    }
    pub fn pending(&self, run: &Run) -> Option<Value> {
        self.early.clone().filter(|_| self.resumes(run))
    }
    /// The answer that came early, and what must not show of it.
    pub async fn early(&self, engine: &Engine, copy: Value) -> Result<(Value, Known)> {
        let what = "The answer that this run waited for";
        let Some(id) = &self.kept else {
            return Ok((copy, Known::default()));
        };
        let mut kept = engine.kept(&format!("{}/early/{id}", self.run)).await?;
        Ok(match kept.remove("") {
            Some(mut row) => (row["value"].take(), Known::of(texts(&row["known"]))),
            None => (withhold_all(copy, what, false), Known::default()),
        })
    }
    pub fn consumed(mut self) -> Result<Value> {
        self.state = LinkState::Consumed;
        self.early = None;
        self.kept = None;
        Ok(serde_json::to_value(self)?)
    }
}
impl Services<'_> {
    /// Durable before the URL is handed out. Asking again in the same step
    /// returns the same waitpoint, so a retry can't leave two of them.
    pub async fn create_waitpoint(&self, wait: WaitRequest) -> Result<CreatedWaitpoint> {
        let (run, step) = self.step.context("only a workflow step can wait")?;
        ensure!(run.test_step.is_none(), "a step test can't wait");
        let flow = self.engine.pinned(run).await?;
        let flow = flow.context("the definition of this run is missing")?;
        let now = self.engine.store.now_ms().await?;
        let mut limit = flow.policy.wait_limit(now);
        if wait.kind == WaitKind::Delay {
            let at = wait.resume_at.context("a delay needs a resume time")?;
            ensure!(
                limit.is_none_or(|end| at <= end),
                "the delay is longer than this workflow's maxSuspensionDays"
            );
            // A delay ends by itself, also when the server was down meanwhile.
            limit = None;
        }
        let token = wait.token.unwrap_or_else(random_token);
        ensure!((32..=256).contains(&token.len()), "invalid resume token");
        let url = match self.resume_url(&token) {
            // A delay resumes by itself, so it doesn't need an address.
            Err(_) if wait.kind == WaitKind::Delay => String::new(),
            url => url?,
        };
        let hash = token_key(&token);
        let copy = wait.response.as_ref().map(|r| self.known.response(r));
        *self.answer.lock().unwrap_or_else(|e| e.into_inner()) = wait.response;
        for _ in 0..8 {
            let existing = self.engine.open_links(&run.id).await?;
            let existing = existing.into_iter().find(|row| {
                row.link.path == step.path && row.link.leg == run.leg && row.link.usable()
            });
            let (key, revision, mut link) = match existing {
                Some(mut row) => {
                    row.link.kind = wait.kind.clone();
                    row.link.resume_at = wait.resume_at;
                    row.link.response = copy.clone();
                    (row.key, row.revision, row.link)
                }
                None => {
                    let id = uuid::Uuid::new_v4().to_string();
                    let link = Link {
                        run: run.id.clone(),
                        waitpoint: id.clone(),
                        path: step.path.clone(),
                        leg: run.leg,
                        kind: wait.kind.clone(),
                        resume_at: wait.resume_at,
                        expires_at: wait.expires_at.into_iter().chain(limit).min(),
                        response: copy.clone(),
                        tokens: vec![],
                        state: LinkState::Open,
                        early: None,
                        kept: None,
                    };
                    (format!("{}/{id}", run.id), 0, link)
                }
            };
            self.engine.resting.opens(&run.id, &key);
            link.tokens.push(hash.clone());
            let id = link.waitpoint.clone();
            let mut batch = Commit::default();
            batch
                .guard(LINKS, &key, revision)
                .put(LINKS, &key, serde_json::to_value(link)?)
                .put(TOKENS, &hash, json!(key));
            match self.engine.store.commit(batch).await {
                Ok(_) => return Ok(CreatedWaitpoint { id, url }),
                Err(e) if e.is_conflict() => continue,
                Err(e) => return Err(e.into()),
            }
        }
        bail!("waitpoint is busy")
    }
}
impl Engine {
    pub(crate) async fn links(&self, run: &str) -> Result<Vec<StoredLink>> {
        let prefix = format!("{run}/");
        let mut links: Vec<StoredLink> = vec![];
        loop {
            let after = links.last().map(|row| row.key.clone());
            let page = self
                .store
                .scan(LINKS, &prefix, after.as_deref(), LINKS_PAGE)
                .await?;
            let last = page.len() < LINKS_PAGE as usize;
            for row in page {
                links.push(StoredLink {
                    link: serde_json::from_value(row.value)?,
                    key: row.key,
                    revision: row.revision,
                });
            }
            if last {
                return Ok(links);
            }
        }
    }
    /// The links that nobody used yet, for the server that executes the run.
    /// Only its steps make new ones, so it reads the used ones once.
    pub(crate) async fn open_links(&self, run: &str) -> Result<Vec<StoredLink>> {
        let mut links = vec![];
        match self.resting.links(run) {
            None => links = self.links(run).await?,
            Some(keys) => {
                let keys: Vec<_> = keys.iter().map(String::as_str).collect();
                for page in keys.chunks(LINKS_PAGE as usize) {
                    for row in self.store.lookup(LINKS, page).await? {
                        links.push(StoredLink {
                            link: serde_json::from_value(row.value)?,
                            key: row.key,
                            revision: row.revision,
                        });
                    }
                }
            }
        }
        let open = |row: &StoredLink| row.link.state == LinkState::Open;
        let noted = links.iter().map(|row| (row.key.as_str(), open(row)));
        self.resting.note_links(run, noted);
        links.retain(open);
        Ok(links)
    }
    pub(crate) async fn link(&self, run: &str, waitpoint: &str) -> Result<Option<StoredLink>> {
        let key = format!("{run}/{waitpoint}");
        let row = self.store.get(LINKS, &key).await?;
        row.value
            .map(|value| {
                Ok(StoredLink {
                    key,
                    revision: row.revision,
                    link: serde_json::from_value(value)?,
                })
            })
            .transpose()
    }
    pub(crate) async fn link_for_token(&self, token: &str) -> Result<Option<StoredLink>> {
        let Some(key) = self.store.get(TOKENS, &token_key(token)).await?.value else {
            return Ok(None);
        };
        let (run, waitpoint) = key
            .as_str()
            .and_then(|key| key.split_once('/'))
            .context("invalid link record")?;
        self.link(run, waitpoint).await
    }
    pub(crate) async fn remove_links(&self, run: &str, batch: &mut Commit) -> Result<()> {
        for row in self.links(run).await? {
            for token in row.link.tokens {
                batch.delete(TOKENS, token);
            }
            batch.delete(LINKS, row.key);
        }
        Ok(())
    }
    /// Use a resume link. Safe to repeat: the first delivery wins.
    pub async fn answer(&self, token: &str, payload: Value) -> Result<Answer> {
        self.answer_with(token, payload.into()).await
    }
    pub(crate) async fn answer_with(&self, token: &str, given: Given) -> Result<Answer> {
        match self.link_for_token(token).await? {
            // Nothing would act on an answer that such a run took.
            Some(row) if !self.can_continue(&row.link.run).await? => Ok(Answer::Gone),
            Some(row) => {
                self.answer_waitpoint(&row.link.run, &row.link.waitpoint, given)
                    .await
            }
            None => Ok(Answer::Unknown),
        }
    }
    pub(crate) async fn answer_waitpoint(
        &self,
        run: &str,
        waitpoint: &str,
        given: Given,
    ) -> Result<Answer> {
        self.limits.admits(&given.payload, "resume payload")?;
        for _ in 0..32 {
            let Some(row) = self.link(run, waitpoint).await? else {
                return Ok(Answer::Unknown);
            };
            match row.link.state {
                LinkState::Consumed => return Ok(Answer::Already),
                LinkState::Closed => return Ok(Answer::Gone),
                LinkState::Open if row.link.early.is_some() => return Ok(Answer::Already),
                LinkState::Open => {}
            }
            let now = self.store.now_ms().await?;
            if !self.contains_run(run).await? || row.link.expires_at.is_some_and(|at| at <= now) {
                return Ok(Answer::Gone);
            }
            let mut job = self.head(run).await?;
            let state = &job.entry.run;
            let waits = state.waiting.as_ref();
            if waits.is_some_and(|wait| wait.waitpoint_id != row.link.waitpoint) {
                // Whether the step that sent this link succeeded.
                job = self.read(run).await?;
            }
            let state = &job.entry.run;
            if state.status.terminal() {
                return Ok(Answer::Gone);
            }
            let next = state.leg + 1;
            let result = if state.waiting.is_some() && row.link.resumes(state) {
                self.resume_with(job, &row, given.clone()).await
            } else if state.paused() {
                // A step that failed after sending its link can't be resumed.
                return Ok(Answer::Gone);
            } else {
                self.keep_early(job, &row, given.clone()).await
            };
            match result {
                Ok(run) => {
                    return Ok(Answer::Resumed {
                        run: Box::new(run),
                        leg: next,
                    });
                }
                Err(e) if crate::journal::conflict(&e) => continue,
                Err(e) => return Err(e),
            }
        }
        bail!("waitpoint is busy")
    }
    async fn keep_early(
        &self,
        job: crate::journal::Job,
        row: &StoredLink,
        given: Given,
    ) -> Result<Run> {
        let mut link = row.link.clone();
        let mut batch = Commit::default();
        let mut known = self.known_to(&link.run).await?;
        known.join(&given.known);
        let copy = known.value(&given.payload);
        // The run is at work and has its own list of secrets.
        let secrets: Vec<_> = given.known.values().collect();
        if is_marked(&copy) || !secrets.is_empty() {
            // Two answers can come at the same time, and only one counts.
            let id = uuid::Uuid::new_v4().to_string();
            let key = format!("{}/early/{id}", link.run);
            link.kept = Some(id);
            let value = json!({"value":given.payload,"known":secrets});
            self.keeper().put(&mut batch, key, &value)?;
        }
        link.early = Some(copy);
        batch
            .guard(crate::journal::RUNS, &link.run, job.revision)
            .guard(LINKS, &row.key, row.revision)
            .put(LINKS, &row.key, serde_json::to_value(&link)?);
        self.store.commit(batch).await?;
        Ok(job.entry.run)
    }
    /// Tell the callers of failed workflows: a page of them, and where the next
    /// page begins. Recorded with the failure itself, so a crash in between only
    /// delays the message. Each has its own result, and `rests` names those to
    /// skip.
    pub(crate) async fn callbacks(
        &self,
        after: Option<String>,
        limit: u32,
        rests: impl Fn(&str) -> bool,
    ) -> Result<(Vec<Outcome>, Option<String>)> {
        let rows = self.store.scan(CALLBACKS, "", after.as_deref(), limit);
        let rows = rows.await?;
        let last = rows.last().filter(|_| rows.len() >= limit as usize);
        let next = last.map(|row| row.key.clone());
        let mut results = vec![];
        for row in rows {
            let name = format!("callback {}", row.key);
            if !rests(&name) {
                let told = self.callback(row.key, &row.value).await;
                results.push((name, told.map(|()| None)));
            }
        }
        Ok((results, next))
    }
    async fn callback(&self, key: String, callback: &Value) -> Result<()> {
        let text = |name: &str| callback[name].as_str().context("invalid callback");
        // The message can have data of the failed run.
        let failed = &callback["payload"]["body"]["data"]["runId"];
        let mut payload = callback["payload"].clone();
        if let Some(failed) = failed.as_str() {
            match self.find(failed).await? {
                Some(failed) => self.share_documents(&failed, text("run")?).await?,
                // Nobody knows any more of which documents the message is.
                None => payload["body"]["data"]["message"] = json!(ERASED),
            }
        }
        let answer = self
            .answer_waitpoint(text("run")?, text("waitpoint")?, payload.into())
            .await?;
        tracing::debug!(?answer, "reported a failed workflow call");
        let mut batch = Commit::default();
        batch.delete(CALLBACKS, key);
        self.store.commit(batch).await?;
        Ok(())
    }
}
impl Run {
    /// Waiting for something other than its own next attempt.
    pub(crate) fn paused(&self) -> bool {
        self.waiting
            .as_ref()
            .is_some_and(|w| w.kind != WaitKind::Retry)
    }
    /// Out of time. A pause is not run time and has its own limit. Earlier
    /// versions left the deadline of a paused run in place.
    pub(crate) fn overdue(&self, now: u64) -> bool {
        !self.paused() && self.deadline.is_some_and(|at| at <= now)
    }
    /// The answer this leg gave: its own response, else what its waitpoint
    /// sends while the run is paused.
    pub fn held_response(&self) -> Option<&RunResponse> {
        self.response
            .as_ref()
            .or_else(|| self.waiting.as_ref()?.response.as_ref())
    }
}
pub(crate) fn failure_callback(run: &Run) -> Result<Option<(String, Value)>> {
    let Some((parent, waitpoint)) = run
        .parent
        .as_ref()
        .and_then(|p| Some((&p.run_id, p.waitpoint_id.as_ref()?)))
    else {
        return Ok(None);
    };
    if !run.status.terminal() || run.status == Status::Succeeded {
        return Ok(None);
    }
    let message = run.error.as_deref().unwrap_or("the called workflow failed");
    let body = json!({"status":"error","data":{"message":message,"runId":run.id}});
    Ok(Some((
        digest(&(parent, waitpoint))?,
        json!({"run":parent,"waitpoint":waitpoint,"payload":{"body":body,"headers":{},"queryParams":{}}}),
    )))
}
