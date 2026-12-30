//! Records that the store has and nobody can read, for example after a fault of
//! the disk. The store works, so nobody waits for them. An operator has to act.
use crate::{Entry, Event, Result, Store, StoreError, Stream};
use base64::{Engine, prelude::BASE64_URL_SAFE_NO_PAD};
use std::fmt;

/// In these namespaces, a key is the name of a document.
const DOCUMENTS: &[&str] = &[
    "reactor.access",
    "reactor.card",
    "reactor.drive",
    "reactor.head",
    "reactor.keyframe-index",
    "reactor.view",
];
/// In these, it is the name of a part of the program. A client chooses the one of
/// a channel, so that is no such name.
const PARTS: &[&str] = &[
    "processor.checkpoint",
    "reactor.settings",
    "runtime.checked",
    "sync.manifest",
];

/// The place of a value that the store cannot read.
#[derive(Clone, PartialEq, Eq)]
pub struct Damage {
    pub namespace: String,
    pub key: String,
    /// To replace the record, guard this one.
    pub revision: u64,
    /// It is an operation of this document, and no record.
    document: Option<String>,
}
impl Damage {
    pub fn new(namespace: &str, key: &str, revision: u64) -> Self {
        Self {
            namespace: namespace.into(),
            key: key.into(),
            revision,
            document: None,
        }
    }
    /// The operation with this ordinal.
    pub fn of_event(stream: &Stream, ordinal: u64) -> Self {
        Self {
            namespace: "operations".into(),
            key: ordinal.to_string(),
            revision: 0,
            document: Some(stream.document_id.clone()),
        }
    }
    /// The ordinal of the operation, if this is one.
    pub fn position(&self) -> Option<u64> {
        self.document.as_ref()?;
        self.key.parse().ok()
    }
    /// The document that this is about, if the store can tell.
    pub fn document(&self) -> Option<String> {
        if self.namespace == "sync.quarantine" {
            // Behind the key of the channel, and before the number of the part.
            return Some(self.key.split('\n').nth(1)?.to_owned());
        }
        if self.document.is_some() || !DOCUMENTS.contains(&self.namespace.as_str()) {
            return self.document.clone();
        }
        let id = BASE64_URL_SAFE_NO_PAD.decode(self.key.split_once(':')?.1);
        String::from_utf8(id.ok()?).ok()
    }
}
/// For the operator. Many keys are a secret or name a person, so the text has
/// only the ones that are neither.
impl fmt::Display for Damage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let namespace = &self.namespace;
        write!(f, "a record in {namespace} is damaged")?;
        if let Some(id) = self.document() {
            write!(f, ", of document {id}")?;
        }
        match self.document.is_some() || PARTS.contains(&namespace.as_str()) {
            true => write!(f, ", with the key {}", self.key),
            false => Ok(()),
        }
    }
}
impl fmt::Debug for Damage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Damage({self})")
    }
}
impl From<Box<Damage>> for StoreError {
    fn from(damage: Box<Damage>) -> Self {
        Self::Damaged(damage)
    }
}
impl From<Damage> for StoreError {
    fn from(damage: Damage) -> Self {
        Self::Damaged(Box::new(damage))
    }
}

/// The next records of a namespace, see [`scan_around`].
#[derive(Debug, Default)]
pub struct Around {
    pub entries: Vec<Entry>,
    pub damaged: Vec<Damage>,
    /// Where the next call goes on, if there can be more.
    pub next: Option<String>,
}
/// Like [`Store::scan`], but a damaged record does not hide the others.
pub async fn scan_around(
    store: &dyn Store,
    namespace: &str,
    prefix: &str,
    after: Option<&str>,
    limit: u32,
) -> Result<Around> {
    let mut found = Around::default();
    let mut after = after.map(str::to_owned);
    let (mut rest, mut step) = (limit, limit);
    while rest > 0 {
        step = step.min(rest);
        match store.scan(namespace, prefix, after.as_deref(), step).await {
            Ok(page) => {
                let count = page.len() as u32;
                after = page.last().map(|entry| entry.key.clone()).or(after);
                found.entries.extend(page);
                // A page over all documents can be short before the end.
                if count == 0 || count < step && !prefix.is_empty() {
                    return Ok(found);
                }
                rest -= count;
                step = step.saturating_mul(2);
            }
            // It is the only one of this page.
            Err(StoreError::Damaged(damage)) if step == 1 => {
                after = Some(damage.key.clone());
                found.damaged.push(*damage);
                rest -= 1;
            }
            Err(StoreError::Damaged(_)) => step /= 2,
            Err(error) => return Err(error),
        }
    }
    found.next = after;
    Ok(found)
}
/// Like [`Store::feed`], but a damaged operation does not hide the others. There
/// can be more if both lists together have `limit` places.
pub async fn feed_around(
    store: &dyn Store,
    after: u64,
    limit: u32,
) -> Result<(Vec<Event>, Vec<Damage>)> {
    let (mut found, mut damaged) = (vec![], vec![]);
    let (mut after, mut rest, mut step) = (after, limit, limit);
    while rest > 0 {
        step = step.min(rest);
        match store.feed(after, step).await {
            Ok(page) => {
                let count = page.len() as u32;
                after = page.last().map_or(after, |event| event.ordinal);
                found.extend(page);
                if count < step {
                    break;
                }
                rest -= count;
                step = step.saturating_mul(2);
            }
            Err(StoreError::Damaged(damage)) => match damage.position() {
                // It is the only one of this page.
                Some(position) if step == 1 => {
                    after = position;
                    damaged.push(*damage);
                    rest -= 1;
                }
                _ if step > 1 => step /= 2,
                _ => return Err(damage.into()),
            },
            Err(error) => return Err(error),
        }
    }
    Ok((found, damaged))
}
/// Like [`Store::lookup`], but a damaged record does not hide the others.
pub async fn lookup_around(
    store: &dyn Store,
    namespace: &str,
    keys: &[&str],
) -> Result<(Vec<Entry>, Vec<Damage>)> {
    let (mut keys, mut damaged) = (keys.to_vec(), vec![]);
    loop {
        match store.lookup(namespace, &keys).await {
            Ok(entries) => return Ok((entries, damaged)),
            Err(StoreError::Damaged(damage)) => {
                keys.retain(|key| *key != damage.key);
                damaged.push(*damage);
            }
            Err(error) => return Err(error),
        }
    }
}
