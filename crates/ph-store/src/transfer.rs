//! Move a whole store in parts, so that no program needs it in its memory.
use crate::{
    Event, Lease, MAX_JSON_DEPTH, Result, Snapshot, StoreError, StoredRecord, lease::NAMESPACE,
    validation,
};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::{Value, value::RawValue};
use std::collections::{BTreeMap, BTreeSet};

/// The text of a JSON value, as the store has it.
pub type Text = Box<RawValue>;

/// A part of the contents of a store. A later line replaces the earlier ones
/// about the same record or document, because a store can change while it is
/// read.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum Line {
    /// In the order of the ordinals.
    Event(Event<Text>),
    /// Also a deleted record, with its last revision.
    Record(StoredRecord<Text>),
    /// The record of an earlier line is gone, see [`crate::Commit::forget`].
    Forgotten { namespace: String, key: String },
    /// The document was purged. Its events in earlier lines do not count.
    Purged(String),
}
impl Line {
    /// About how much memory the line needs.
    pub fn size(&self) -> usize {
        ROW + match self {
            Self::Event(event) => event.payload.get().len(),
            Self::Record(record) => record.value.as_ref().map_or(0, |value| value.get().len()),
            Self::Forgotten { .. } | Self::Purged(_) => 0,
        }
    }
}

#[derive(Debug, Default)]
pub struct Page {
    pub lines: Vec<Line>,
    /// Set on the last page. All lines together are the store at this moment,
    /// with this head.
    pub head: Option<u64>,
}

/// Reads a whole store as it is at one moment, while others change it. The
/// last page fails with a conflict if somebody purged a document after this
/// moment, because the pages would bring it back.
#[async_trait]
pub trait Export: Send {
    /// The next page has about 1 MB, or one line if that is larger. The last ones
    /// of a store that changes can have 16 MB. Do not call this again after the
    /// last page.
    async fn next(&mut self) -> Result<Page>;
}

/// Fills an empty store. Nobody can use the store before `finish` returns. If
/// that never happens, the store stays empty, or it refuses everything except
/// another import, which then starts again.
#[async_trait]
pub trait Import: Send {
    /// Pass about as much at once as one page of an export has.
    async fn add(&mut self, lines: Vec<Line>) -> Result<()>;
    async fn finish(self: Box<Self>, head: u64) -> Result<()>;
}

/// Copy everything into an empty store. Returns the head.
pub async fn copy(from: &mut dyn Export, to: &dyn crate::Store) -> Result<u64> {
    fill(from, to.begin_import().await?).await
}
pub(crate) async fn fill(from: &mut dyn Export, mut to: Box<dyn Import + '_>) -> Result<u64> {
    loop {
        let page = from.next().await?;
        to.add(page.lines).await?;
        if let Some(head) = page.head {
            to.finish(head).await?;
            return Ok(head);
        }
    }
}

/// Text of one page.
pub(crate) const PAGE: usize = 1_000_000;
/// The names and the numbers of a line.
pub(crate) const ROW: usize = 200;

/// What is still free in a page. The first line always fits.
pub(crate) struct Room {
    left: usize,
    empty: bool,
}
impl Room {
    pub fn new(size: usize) -> Self {
        Self {
            left: size,
            empty: true,
        }
    }
    #[cfg(any(
        feature = "embedded",
        all(feature = "sql", not(target_arch = "wasm32"))
    ))]
    pub fn is_full(&self) -> bool {
        self.left == 0
    }
    pub fn take(&mut self, size: usize) -> bool {
        let fits = self.empty || size <= self.left;
        self.left = if fits {
            self.left.saturating_sub(size)
        } else {
            0
        };
        self.empty = false;
        fits
    }
}

pub(crate) fn purged() -> StoreError {
    let text = "the purge of a document during the export. Start the export again";
    StoreError::Conflict(text.into())
}
fn invalid(text: &str) -> StoreError {
    StoreError::Invalid(text.into())
}
fn text(value: &Value) -> Result<Text> {
    serde_json::value::to_raw_value(value).map_err(|e| StoreError::Backend(e.to_string()))
}
/// No store could read a value that is not in these limits.
fn value(text: &RawValue) -> Result<Value> {
    let value = serde_json::from_str(text.get());
    let value = value.map_err(|e| StoreError::Invalid(format!("a value is not valid: {e}")))?;
    validation::json(&value, MAX_JSON_DEPTH)?;
    Ok(value)
}

/// The purges that have rows left. They would hide the document of an import.
const PURGES: &str = "store.purges";
/// How far an import is, until its end. See [`crate::embedded::Importing`].
pub(crate) const IMPORT: &str = "store.import";

/// What an import has to know about its earlier lines.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub(crate) struct Checks {
    /// The last ordinal.
    last: u64,
    gap: bool,
    purge: bool,
}
impl Checks {
    /// Check one line, apart from its place in its stream. No process keeps
    /// its leases over a restore, so this ends them.
    pub fn line(&mut self, line: &mut Line) -> Result<()> {
        if let Line::Record(StoredRecord { namespace, .. }) | Line::Forgotten { namespace, .. } =
            &line
            && [PURGES, IMPORT].contains(&namespace.as_str())
        {
            return Err(StoreError::Invalid(format!(
                "the namespace {namespace} is only for a store"
            )));
        }
        match line {
            Line::Event(event) => {
                value(&event.payload)?;
                event.validate()?;
                if event.ordinal <= self.last {
                    return Err(invalid("inconsistent event ordinal"));
                }
                self.gap |= event.ordinal != self.last + 1;
                self.last = event.ordinal;
            }
            Line::Record(record) => {
                validation::key(&record.namespace, &record.key)?;
                validation::counter(record.revision)?;
                if record.revision == 0 {
                    return Err(invalid("a record has no revision"));
                }
                let found = record.value.as_deref().map(value).transpose()?;
                if record.namespace == NAMESPACE
                    && let Some(lease) = found
                {
                    let lease: Lease = serde_json::from_value(lease)
                        .map_err(|_| invalid("invalid lease snapshot"))?;
                    lease.validate(&record.key, record.revision)?;
                    record.value = None;
                    record.revision = validation::increment(record.revision)?;
                }
            }
            Line::Forgotten { namespace, key } => validation::key(namespace, key)?,
            Line::Purged(id) => {
                validation::document(id)?;
                self.purge = true;
            }
        }
        Ok(())
    }
    pub fn end(&self, head: u64) -> Result<()> {
        validation::counter(head)?;
        // Only a purge removes ordinals.
        if self.last > head || (!self.purge && (self.gap || self.last != head)) {
            return Err(invalid("the head does not match the operations"));
        }
        Ok(())
    }
}

/// Lines that are in memory already.
struct Parts<T> {
    lines: std::vec::IntoIter<T>,
    /// The first line that did not fit into the last page.
    next: Option<Line>,
    head: u64,
    /// The last page asks if the store purged a document since.
    changed: Option<Changed>,
}
type Changed = Box<dyn FnOnce() -> Result<bool> + Send>;
#[async_trait]
impl<T: Into<Line> + Send> Export for Parts<T> {
    async fn next(&mut self) -> Result<Page> {
        let mut room = Room::new(PAGE);
        let mut lines = Vec::new();
        while let Some(line) = self.next.take().or_else(|| self.lines.next().map(T::into)) {
            if !room.take(line.size()) {
                self.next = Some(line);
                return Ok(Page { lines, head: None });
            }
            lines.push(line);
        }
        if let Some(changed) = self.changed.take()
            && changed()?
        {
            return Err(purged());
        }
        let head = Some(self.head);
        Ok(Page { lines, head })
    }
}
pub(crate) fn parts<T: Into<Line> + Send>(
    lines: Vec<T>,
    head: u64,
    changed: impl FnOnce() -> Result<bool> + Send + 'static,
) -> impl Export {
    Parts {
        lines: lines.into_iter(),
        next: None,
        head,
        changed: Some(Box::new(changed)),
    }
}

impl Snapshot {
    /// Read this snapshot like a store.
    pub fn into_export(self) -> Result<Box<dyn Export>> {
        self.validate()?;
        let events = self.events.into_iter().map(|event| {
            let payload = text(&event.payload)?;
            Ok(Line::Event(event.with(payload)))
        });
        let records = self.records.into_iter().map(|record| {
            let value = record.value.as_ref().map(text).transpose()?;
            Ok(Line::Record(record.with(value)))
        });
        let purged = self.purged.into_iter().map(|id| Ok(Line::Purged(id)));
        let lines = events.chain(records).chain(purged);
        let lines = lines.collect::<Result<_>>()?;
        Ok(Box::new(parts(lines, self.head, || Ok(false))))
    }
    /// Read a whole store into memory.
    pub(crate) async fn collect(export: &mut dyn Export) -> Result<Self> {
        let (mut events, mut records) = (Vec::new(), BTreeMap::new());
        let mut purged = BTreeSet::new();
        let head = loop {
            let page = export.next().await?;
            for line in page.lines {
                match line {
                    Line::Event(event) => {
                        let payload = value(&event.payload)?;
                        events.push(event.with(payload));
                    }
                    Line::Record(record) => {
                        let value = record.value.as_deref().map(value).transpose()?;
                        let record = record.with(value);
                        let name = (record.namespace.clone(), record.key.clone());
                        records.insert(name, record);
                    }
                    Line::Forgotten { namespace, key } => {
                        records.remove(&(namespace, key));
                    }
                    Line::Purged(id) => {
                        purged.insert(id);
                    }
                }
            }
            if let Some(head) = page.head {
                break head;
            }
        };
        // Nothing follows for a document after its purge.
        events.retain(|event: &Event| !purged.contains(&event.stream.document_id));
        Ok(Self {
            version: crate::SNAPSHOT_VERSION,
            head,
            records: records.into_values().collect(),
            events,
            purged: purged.into_iter().collect(),
        })
    }
}
