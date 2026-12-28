use crate::{
    Calendar, Dimension, Filter, Period, Series, query,
    rows::{Additions, Need, Rows, bare, has_text},
};
use anyhow::{Result, ensure};
#[cfg(feature = "graph")]
use ph_api::RequestContext;
use ph_processors::{Projection, ProjectionRecord};
#[cfg(feature = "graph")]
use ph_sdk::Fault;
use ph_sdk::{
    DOCUMENT, DocumentKey, GLOBAL, Reactor,
    reactor::{Header, unless_closed},
};
use serde_json::Value;
use std::collections::BTreeMap;
use tokio::sync::broadcast;

/// Explicitly distinguish a trusted local worker from a server request.
/// Even an administrator's document projections still use the bound view.
#[derive(Clone, Copy)]
pub(crate) enum Access<'a> {
    #[cfg(feature = "graph")]
    Request(&'a RequestContext),
    Owner(&'a Reactor),
}
impl Access<'_> {
    pub(crate) fn check(self) -> Result<()> {
        match self {
            #[cfg(feature = "graph")]
            Self::Request(ctx) => {
                ctx.valid()?;
                ensure!(ctx.is_server() || ctx.is_admin()?, Fault::FORBIDDEN);
                Ok(())
            }
            Self::Owner(reactor) => reactor.check_author(),
        }
    }
    async fn get(self, key: &DocumentKey) -> Result<Option<ph_sdk::Document>> {
        match self {
            #[cfg(feature = "graph")]
            Self::Request(ctx) => ctx.get(key).await,
            Self::Owner(reactor) => reactor.local().get(key).await,
        }
    }
    /// Whether the caller can read the document in the state of this entry.
    async fn shows(self, entry: &ProjectionRecord) -> Result<bool> {
        let doc = unless_closed(self.get(&entry.key).await)?.flatten();
        Ok(doc.is_some_and(|doc| {
            doc.key() == entry.key
                && doc.state.get(GLOBAL).is_some()
                && [GLOBAL, DOCUMENT]
                    .iter()
                    .all(|&scope| doc.revisions.get(scope) == entry.revisions.get(scope))
        }))
    }
}

/// The rows of a source changed, or the rows of the sources below it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SourceChange {
    pub source: String,
    /// The process that wrote the rows, if it named itself.
    pub origin: Option<String>,
}
#[derive(Clone)]
pub struct Analytics {
    reactor: Reactor,
    rows: Rows,
    projection: Option<Projection>,
    updates: broadcast::Sender<SourceChange>,
}

impl Analytics {
    pub fn new(reactor: Reactor) -> Self {
        Self {
            rows: Rows::new(reactor.store().clone()),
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
    /// Receivers get each change after its commit. An overflow requires a rescan.
    pub fn subscribe(&self) -> broadcast::Receiver<SourceChange> {
        self.updates.subscribe()
    }
    /// Host-owned sources are visible to policy-wide readers. Store document
    /// data through `from_documents` to retain its independent access control.
    /// The labels of the dimensions belong to their paths, in every source.
    pub async fn add_series_values(&self, values: &[Series]) -> Result<()> {
        let rows = values.iter().map(|row| (row.clone(), None));
        self.add(rows, None).await
    }
    /// Add rows, each with the label of any path that has rows.
    pub(crate) async fn add(
        &self,
        values: impl IntoIterator<Item = (Series, Option<Dimension>)>,
        origin: Option<&str>,
    ) -> Result<()> {
        let mut additions = Additions::default();
        for (row, label) in values {
            row.validate()?;
            additions.push(row, label);
        }
        self.rows.change(&additions, false).await?;
        for source in additions.sources() {
            self.announce(source, origin);
        }
        Ok(())
    }
    pub async fn replace_source(&self, source: &str, values: Vec<Series>) -> Result<usize> {
        ensure!(!source.is_empty() && source.len() <= 1024, "invalid source");
        let mut additions = Additions::default();
        additions.touch(source);
        for row in values {
            ensure!(row.source == source, "source mismatch");
            row.validate()?;
            additions.push(row, None);
        }
        let removed = self.rows.change(&additions, true).await?;
        self.announce(source, None);
        Ok(removed)
    }
    pub async fn clear_source(&self, source: &str) -> Result<usize> {
        self.replace_source(source, vec![]).await
    }
    /// Remove the rows of this source and of all sources below it.
    pub(crate) async fn clear_below(&self, source: &str) -> Result<usize> {
        let mut additions = Additions::default();
        for source in self.rows.sources(source).await? {
            additions.touch(&source);
        }
        self.rows.change(&additions, true).await
    }
    pub(crate) fn announce(&self, source: &str, origin: Option<&str>) {
        // Nobody may listen.
        let _ = self.updates.send(SourceChange {
            source: source.to_owned(),
            origin: origin.map(str::to_owned),
        });
    }
    pub(crate) fn rows(&self) -> &Rows {
        &self.rows
    }
    /// Convert the rows of an earlier version now, instead of before the first
    /// use. Without such rows it does nothing.
    pub async fn prepare(&self) -> Result<()> {
        self.rows.convert().await
    }
    pub(crate) fn owner(&self) -> Access<'_> {
        Access::Owner(&self.reactor)
    }
    pub async fn local_series(&self, filter: &Filter) -> Result<Vec<Period>> {
        query(
            &self.load(self.owner(), &filter.need()?).await?,
            filter,
            Calendar::Powerhouse,
        )
    }
    #[cfg(feature = "graph")]
    pub async fn series(&self, ctx: &RequestContext, filter: &Filter) -> Result<Vec<Period>> {
        query(
            &self.load(Access::Request(ctx), &filter.need()?).await?,
            filter,
            Calendar::Powerhouse,
        )
    }
    /// The rows for a query. The rows of the sources all show one commit. Each
    /// document counts only while its entry matches what the caller can read.
    pub(crate) async fn load(&self, ctx: Access<'_>, need: &Need) -> Result<Vec<Series>> {
        ctx.check()?;
        let mut rows = self.rows.select(need).await?;
        let mut page = self.documents(None).await?;
        while let Some((entries, next)) = page {
            for entry in entries {
                let mut wanted = vec![];
                for mut row in serde_json::from_value::<Vec<Series>>(entry.data.clone())? {
                    row.name_metric();
                    if need.wants(&row)? {
                        wanted.push(row);
                    }
                }
                if !wanted.is_empty() && ctx.shows(&entry).await? {
                    rows.extend(wanted);
                }
            }
            page = match next {
                Some(after) => self.documents(Some(&after)).await?,
                None => None,
            };
        }
        ctx.check()?;
        Ok(rows)
    }
    /// Every path of a dimension. A path has no texts until it gets a label.
    pub(crate) async fn paths(&self, ctx: Access<'_>) -> Result<Vec<(String, Dimension)>> {
        ctx.check()?;
        let mut found = BTreeMap::new();
        for known in self.rows.paths().await? {
            found.insert((known.dimension, known.value.path.clone()), known.value);
        }
        let mut page = self.documents(None).await?;
        while let Some((entries, next)) = page {
            for entry in entries {
                let mut new = vec![];
                let rows: Vec<Series> = serde_json::from_value(entry.data.clone())?;
                for (name, mut value) in rows.into_iter().flat_map(|row| row.dimensions) {
                    value.path = bare(&value.path).to_owned();
                    let key = (name, value.path.clone());
                    let known = found.get(&key);
                    if known.is_none_or(|known| has_text(&value) && !has_text(known)) {
                        new.push((key, value));
                    }
                }
                // A document that adds nothing needs no check.
                if !new.is_empty() && ctx.shows(&entry).await? {
                    found.extend(new);
                }
            }
            page = match next {
                Some(after) => self.documents(Some(&after)).await?,
                None => None,
            };
        }
        ctx.check()?;
        let found = found.into_iter();
        Ok(found.map(|((name, _), value)| (name, value)).collect())
    }
    async fn documents(&self, after: Option<&str>) -> Result<Option<Page>> {
        match &self.projection {
            Some(table) => Ok(Some(table.page(after, 256).await?)),
            None => Ok(None),
        }
    }
}
type Page = (Vec<ProjectionRecord>, Option<String>);
