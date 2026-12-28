//! The calls of a piece webhook that wait for their trigger. A row has only
//! what decides its turn. The vault seals the call itself like the values of a
//! run, because its headers prove who sent it.
use crate::{Engine, Failure, Result, Value, json, sealed::files};
use anyhow::{Context, bail, ensure};
use ph_secrets::CALL_VALUES;
use ph_store::{Commit, Entry};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use uuid::Uuid;

/// `<workflow>/<due>/<id>`, so that the first row is due first.
const CALLS: &str = "workflow.sources.calls";
/// How many of them a workflow has. No row is zero.
const COUNTS: &str = "workflow.sources.calls.count";
/// The rows of earlier versions, `<workflow>/<id>`.
const INBOX: &str = "workflow.sources.inbox";
/// The most calls that wait for one workflow.
const MOST: usize = 1024;

#[derive(Clone, Serialize, Deserialize)]
struct Row {
    attempts: u32,
    /// The call itself, on a server without a vault.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    payload: Option<Value>,
}
pub(crate) struct Waiting {
    flow: String,
    id: String,
    pub due: u64,
    row: Row,
}
impl Waiting {
    fn key(&self) -> String {
        format!("{}/{:020}/{}", self.flow, self.due, self.id)
    }
    fn value_key(&self) -> String {
        format!("{}/{}", self.flow, self.id)
    }
    fn read(flow: &str, entry: Entry) -> Result<Self> {
        let rest = entry.key.strip_prefix(flow).unwrap_or_default();
        let (due, id) = rest
            .trim_start_matches('/')
            .split_once('/')
            .context("invalid record of a waiting call")?;
        Ok(Self {
            flow: flow.to_owned(),
            id: id.to_owned(),
            due: due.parse()?,
            row: serde_json::from_value(entry.value)?,
        })
    }
    pub fn attempts(&self) -> u32 {
        self.row.attempts
    }
    /// It takes its turn again at this time.
    pub fn again(self, attempts: u32, due: u64, commit: &mut Commit) {
        commit.forget(CALLS, self.key());
        let next = Self {
            due,
            row: Row {
                attempts,
                ..self.row
            },
            ..self
        };
        commit.put(CALLS, next.key(), json!(next.row));
    }
}

impl Engine {
    /// Store a call. Its sender gets an error if too many wait.
    pub(crate) async fn add_call(&self, flow: &str, payload: Value) -> Result<()> {
        let most = self.limits.max_queued.min(MOST);
        let due = self.store.now_ms().await?;
        let (call, mut commit) = self.new_call(flow, Uuid::now_v7().to_string(), payload)?;
        let call = Waiting { due, ..call };
        commit.put(CALLS, call.key(), json!(call.row));
        self.count_calls(flow, commit, |count| {
            ensure!(count < most, "too many deliveries are waiting");
            Ok(count + 1)
        })
        .await
    }
    fn new_call(&self, flow: &str, id: String, payload: Value) -> Result<(Waiting, Commit)> {
        let mut commit = Commit::default();
        let mut call = Waiting {
            flow: flow.to_owned(),
            id,
            due: 0,
            row: Row {
                attempts: 0,
                payload: None,
            },
        };
        if let Some(vault) = self.secrets.vault() {
            let (key, text) = (call.value_key(), payload.to_string());
            let sealed = vault.seal_record(CALL_VALUES, &key, &text)?;
            // The cleanup of unused files cannot read the sealed text.
            commit.put(
                CALL_VALUES,
                key,
                json!({"sealed":sealed,"files":files(&text)}),
            );
        } else {
            call.row.payload = Some(payload);
        }
        Ok((call, commit))
    }
    /// The workflows that have a waiting call.
    pub(crate) async fn called(&self) -> Result<BTreeSet<String>> {
        let mut flows = BTreeSet::new();
        let mut after: Option<String> = None;
        loop {
            let rows = self.store.scan(COUNTS, "", after.as_deref(), 256).await?;
            let last = rows.len() < 256;
            after = rows.last().map(|row| row.key.clone());
            flows.extend(rows.into_iter().map(|row| row.key));
            if last {
                return Ok(flows);
            }
        }
    }
    /// The call of this workflow that is due first, maybe later than now.
    pub(crate) async fn first_call(&self, flow: &str) -> Result<Option<Waiting>> {
        let rows = self.store.scan(CALLS, &format!("{flow}/"), None, 1).await?;
        let row = rows.into_iter().next();
        row.map(|row| Waiting::read(flow, row)).transpose()
    }
    pub(crate) async fn payload_of(
        &self,
        call: &Waiting,
    ) -> Result<std::result::Result<Value, Failure>> {
        if let Some(payload) = &call.row.payload {
            return Ok(Ok(payload.clone()));
        }
        let key = call.value_key();
        let kept = self.store.get(CALL_VALUES, &key).await?.value;
        let opened = self.secrets.vault().and_then(|vault| {
            let sealed = kept.as_ref()?["sealed"].as_str()?;
            let text = vault.open_record(CALL_VALUES, &key, sealed).ok()?;
            serde_json::from_str(text.expose()).ok()
        });
        Ok(opened.ok_or_else(|| {
            let text = "the master key of this server cannot open this webhook delivery";
            Failure::new("ValueUnavailable", text)
        }))
    }
    /// Remove a call together with what became of it.
    pub(crate) async fn end_call(&self, call: &Waiting, mut commit: Commit) -> Result<()> {
        commit.forget(CALLS, call.key());
        if call.row.payload.is_none() {
            commit.forget(CALL_VALUES, call.value_key());
        }
        let less = |count: usize| Ok(count.saturating_sub(1));
        self.count_calls(&call.flow, commit, less).await
    }
    /// Nobody will take the calls of this workflow.
    pub(crate) async fn clear_calls(&self, flow: &str) -> Result<()> {
        let prefix = format!("{flow}/");
        self.clear(INBOX, &prefix).await?;
        loop {
            // A call that comes now changes the number, and is found next.
            let count = self.store.get(COUNTS, flow).await?;
            let rows = self.store.scan(CALLS, &prefix, None, 256).await?;
            if rows.is_empty() && count.value.is_none() {
                return Ok(());
            }
            let last = rows.len() < 256;
            let left = count.value.as_ref().and_then(Value::as_u64).unwrap_or(0);
            let left = left.saturating_sub(rows.len() as u64);
            let mut commit = Commit::default();
            commit.guard(COUNTS, flow, count.revision);
            for row in rows {
                let call = Waiting::read(flow, row)?;
                commit.forget(CALLS, call.key());
                commit.forget(CALL_VALUES, call.value_key());
            }
            match last || left == 0 {
                true => commit.delete(COUNTS, flow),
                false => commit.put(COUNTS, flow, json!(left)),
            };
            match self.store.commit(commit).await {
                Ok(_) if last => return Ok(()),
                Err(e) if !e.is_conflict() => return Err(e.into()),
                _ => {}
            }
        }
    }
    /// Commit this together with the new number of waiting calls.
    async fn count_calls(
        &self,
        flow: &str,
        commit: Commit,
        change: impl Fn(usize) -> Result<usize>,
    ) -> Result<()> {
        // Many calls can come at once. Only other servers make a conflict.
        let _turn = self.calls.lock().await;
        for _ in 0..32 {
            let row = self.store.get(COUNTS, flow).await?;
            let count = row.value.as_ref().and_then(Value::as_u64).unwrap_or(0) as usize;
            let next = change(count)?;
            let mut commit = commit.clone();
            if next != count {
                commit.guard(COUNTS, flow, row.revision);
                match next {
                    0 => commit.delete(COUNTS, flow),
                    next => commit.put(COUNTS, flow, json!(next)),
                };
            }
            if commit.changes.is_empty() && commit.forgotten.is_empty() {
                return Ok(());
            }
            match self.store.commit(commit).await {
                Ok(_) => return Ok(()),
                Err(e) if e.is_conflict() => {}
                Err(e) => return Err(e.into()),
            }
        }
        bail!("the webhook deliveries of this workflow are busy")
    }
    /// Give the rows of an earlier version their new form. During an update, a
    /// server with that version can still add some.
    pub(crate) async fn adopt_calls(&self) -> Result<()> {
        #[derive(Deserialize)]
        struct Former {
            payload: Value,
            attempts: u32,
            due: u64,
        }
        loop {
            let rows = self.store.scan(INBOX, "", None, 32).await?;
            if rows.is_empty() {
                return Ok(());
            }
            for row in rows {
                let (flow, id) = row
                    .key
                    .rsplit_once('/')
                    .context("invalid record of a waiting call")?;
                let former: Former = serde_json::from_value(row.value)?;
                let (mut call, mut commit) = self.new_call(flow, id.into(), former.payload)?;
                (call.due, call.row.attempts) = (former.due, former.attempts);
                commit
                    .put(CALLS, call.key(), json!(call.row))
                    .guard(INBOX, &row.key, row.revision)
                    .delete(INBOX, &row.key);
                let added = self.count_calls(flow, commit, |count| Ok(count + 1)).await;
                // Another server can have taken it.
                if added.is_err() && self.store.get(INBOX, &row.key).await?.revision == row.revision
                {
                    return added;
                }
            }
        }
    }
}
