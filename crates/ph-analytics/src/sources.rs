use crate::{Calendar, Filter, Period, Series, query};
use anyhow::{Result, bail, ensure};
#[cfg(not(target_arch = "wasm32"))]
use ph_api::RequestContext;
use ph_processors::Projection;
use ph_sdk::Fault;
use ph_sdk::{DOCUMENT, DocumentKey, GLOBAL, Reactor, reactor::Header};
use ph_store::Commit;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use tokio::sync::broadcast;

/// Explicitly distinguish a trusted local worker from a server request.
/// Even an administrator's document projections still use the bound view.
#[derive(Clone, Copy)]
pub(crate) enum Access<'a> {
    #[cfg(not(target_arch = "wasm32"))]
    Request(&'a RequestContext),
    Owner(&'a Reactor),
}
impl Access<'_> {
    pub(crate) fn check(self) -> Result<()> {
        match self {
            #[cfg(not(target_arch = "wasm32"))]
            Self::Request(ctx) => {
                ensure!(ctx.is_admin()?, Fault::FORBIDDEN);
                Ok(())
            }
            Self::Owner(reactor) => reactor.check_author(),
        }
    }
    async fn get(self, key: &DocumentKey) -> Result<Option<ph_sdk::Document>> {
        match self {
            #[cfg(not(target_arch = "wasm32"))]
            Self::Request(ctx) => ctx.get(key).await,
            Self::Owner(reactor) => reactor.local().get(key).await,
        }
    }
}

const SOURCES: &str = "analytics.sources";
const REV: &str = "analytics.snapshot";
fn slot(s: &str) -> String {
    hex::encode(Sha256::digest(s.as_bytes()))
}

#[derive(Clone)]
pub struct Analytics {
    reactor: Reactor,
    projection: Option<Projection>,
    updates: broadcast::Sender<String>,
}

impl Analytics {
    pub fn new(reactor: Reactor) -> Self {
        Self {
            reactor,
            projection: None,
            updates: broadcast::channel(256).0,
        }
    }
    /// Materialize a series per active document. Only public model content
    /// is supplied to this mapper. The caller's read access is checked at query time.
    pub fn from_documents(
        reactor: Reactor,
        revision: impl Into<String>,
        map: impl Fn(&Header, &Value) -> Result<Vec<Series>> + Send + Sync + 'static,
    ) -> Self {
        let projection =
            Projection::new(reactor.clone(), "analytics.documents", revision, move |d| {
                let rows = map(&d.header, &d.state[GLOBAL])?;
                for row in &rows {
                    row.validate()?;
                }
                Ok(if rows.is_empty() {
                    None
                } else {
                    Some(serde_json::to_value(&rows)?)
                })
            });
        Self {
            projection: Some(projection),
            ..Self::new(reactor)
        }
    }
    pub fn document_counts(reactor: Reactor) -> Self {
        Self::from_documents(reactor, "document-counts/1", |header, _| {
            Ok(vec![
                Series::single(&header.id, &header.created_at_utc_iso, "Count", 1.)
                    .dimension("model", &header.document_type)
                    .dimension("branch", &header.branch),
            ])
        })
    }
    pub fn processor(&self) -> Option<Projection> {
        self.projection.clone()
    }
    /// Receivers get the post-commit source name. An overflow requires a rescan.
    pub fn subscribe(&self) -> broadcast::Receiver<String> {
        self.updates.subscribe()
    }
    /// Host-owned sources are visible to policy-wide readers. Store document
    /// data through `from_documents` to retain its independent access control.
    pub async fn add_series_values(&self, values: &[Series]) -> Result<()> {
        let mut grouped = BTreeMap::<String, Vec<Series>>::new();
        for row in values {
            row.validate()?;
            grouped
                .entry(row.source.clone())
                .or_default()
                .push(row.clone());
        }
        if !grouped.is_empty() {
            self.change(grouped, false).await?;
        }
        Ok(())
    }
    pub async fn replace_source(&self, source: &str, values: Vec<Series>) -> Result<usize> {
        ensure!(!source.is_empty() && source.len() <= 1024, "invalid source");
        for row in &values {
            ensure!(row.source == source, "source mismatch");
            row.validate()?;
        }
        self.change(BTreeMap::from([(source.to_string(), values)]), true)
            .await
    }
    pub async fn clear_source(&self, source: &str) -> Result<usize> {
        self.replace_source(source, vec![]).await
    }
    pub(crate) async fn change(
        &self,
        values: BTreeMap<String, Vec<Series>>,
        replace: bool,
    ) -> Result<usize> {
        let store = self.reactor.store();
        for _ in 0..32 {
            let mut b = Commit::default();
            let mut removed = 0;
            for (source, add) in &values {
                let k = slot(source);
                let current = store.get(SOURCES, &k).await?;
                b.guard(SOURCES, &k, current.revision);
                let mut rows: Vec<Series> = current
                    .value
                    .map(serde_json::from_value)
                    .transpose()?
                    .unwrap_or_default();
                if replace {
                    removed += rows.len();
                    rows.clear();
                }
                rows.extend_from_slice(add);
                if rows.is_empty() {
                    b.delete(SOURCES, &k);
                } else {
                    b.put(SOURCES, &k, serde_json::to_value(rows)?);
                }
            }
            b.put(REV, "sources", Value::Bool(true));
            match store.commit(b).await {
                Err(e) if e.is_conflict() => continue,
                Err(e) => return Err(e.into()),
                Ok(_) => {
                    for source in values.keys() {
                        let _ = self.updates.send(source.clone());
                    }
                    return Ok(removed);
                }
            }
        }
        bail!("analytics source contention")
    }
    pub(crate) fn owner(&self) -> Access<'_> {
        Access::Owner(&self.reactor)
    }
    pub async fn local_series(&self, filter: &Filter) -> Result<Vec<Period>> {
        query(
            &self.load(self.owner()).await?,
            filter,
            Calendar::Powerhouse,
        )
    }
    #[cfg(not(target_arch = "wasm32"))]
    pub async fn series(&self, ctx: &RequestContext, filter: &Filter) -> Result<Vec<Period>> {
        query(
            &self.load(Access::Request(ctx)).await?,
            filter,
            Calendar::Powerhouse,
        )
    }
    pub(crate) async fn load(&self, ctx: Access<'_>) -> Result<Vec<Series>> {
        ctx.check()?;
        let store = self.reactor.store();
        for _ in 0..4 {
            let rev = store.get(REV, "sources").await?.revision;
            let mut rows = vec![];
            let mut after = None;
            loop {
                let entries = store.scan(SOURCES, "", after.as_deref(), 256).await?;
                let done = entries.len() < 256;
                for e in entries {
                    let additions: Vec<Series> = serde_json::from_value(e.value)?;
                    rows.extend(additions);
                    after = Some(e.key);
                }
                if done {
                    break;
                }
            }
            if store.get(REV, "sources").await?.revision != rev {
                continue;
            }
            if let Some(table) = &self.projection {
                let mut after = None;
                loop {
                    let (entries, next) = table.page(after.as_deref(), 256).await?;
                    for e in entries {
                        let key: DocumentKey = e.key;
                        if let Some(doc) = ctx.get(&key).await?
                            && doc.key() == key
                            && doc.state.get(GLOBAL).is_some()
                            && [GLOBAL, DOCUMENT]
                                .iter()
                                .all(|&scope| doc.revisions.get(scope) == e.revisions.get(scope))
                        {
                            rows.extend(serde_json::from_value::<Vec<Series>>(e.data)?);
                        }
                    }
                    after = next;
                    if after.is_none() {
                        break;
                    }
                }
            }
            ctx.check()?;
            return Ok(rows);
        }
        bail!("analytics sources changed during query")
    }
}
