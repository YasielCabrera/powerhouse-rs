//! A store that moved to another server. It stays readable, and refuses every
//! change, in each process and after each start.
//!
//! The mark is a record, so a reader finds the address. In a database the
//! version of the store also changes with it. So a commit needs no other read
//! to find out, and a program that does not know the mark refuses the store.
//! An export leaves the mark out, so a copy of the store takes changes.
use crate::{Commit, Result, Store, StoreError, layout, lease};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::{collections::BTreeSet, sync::Arc};

pub(crate) const NAMESPACE: &str = "runtime.moved";
const KEY: &str = "store";
/// The move that brought this store here.
pub(crate) const ARRIVED: &str = "arrived";
/// See [`Moves`].
pub(crate) const MOVES: &str = "new";

/// What a program notes about itself, and what is not the data of the store. A
/// server on a closed store starts and reads, so it goes on to write these.
const PROGRAM: &[&str] = &[
    lease::NAMESPACE,
    lease::LENGTHS,
    "attachments.names",
    "attachments.names.position",
    "attachments.references",
    "extensions.descriptions",
    "extensions.plugins",
    "runtime.boot",
    "runtime.changes",
    "runtime.changes.items",
    "runtime.checked",
    "runtime.definitions",
    "runtime.due",
    "runtime.duties",
    "runtime.objects",
    "runtime.used-models",
    "runtime.workers",
    "sync.drive",
    "sync.manifest",
    "sync.sweep",
];

/// Where a store moved to.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Moved {
    /// The address of the new server, for people.
    pub to: String,
    /// The move, so that a second run knows its own mark.
    pub id: String,
    /// In milliseconds since 1970.
    pub at: u64,
    /// The new server itself, whose address can be another one than `to`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target: Option<String>,
}

/// Which moves a new store takes. It keeps this until it has data.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Moves {
    /// The only one whose archive it takes. Without it, the store takes an
    /// archive that is of no move.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub waits: Option<String>,
    /// Somebody gave these up, so it never takes them.
    #[serde(skip_serializing_if = "BTreeSet::is_empty")]
    pub refused: BTreeSet<String>,
}
impl Moves {
    /// The record of an open store with its revision.
    pub async fn read(store: &(impl Store + ?Sized)) -> Result<(u64, Self)> {
        let record = store.get(NAMESPACE, MOVES).await?;
        Ok((record.revision, Self::of(record.value)?))
    }
    pub(crate) fn of(value: Option<serde_json::Value>) -> Result<Self> {
        let moves = value.map(serde_json::from_value).transpose();
        let moves = moves.map_err(|e| StoreError::Backend(format!("invalid moves: {e}")))?;
        Ok(moves.unwrap_or_default())
    }
    /// Wait for this move. False if somebody gave it up.
    pub fn wait(&mut self, id: &str) -> bool {
        let takes = !self.refused.contains(id);
        if takes {
            self.waits = Some(id.into());
        }
        takes
    }
    pub fn refuse(&mut self, id: &str) {
        self.waits.take_if(|own| own == id);
        self.refused.insert(id.into());
    }
    /// Whether the store takes an archive of this move, or of none.
    pub fn admits(&self, id: Option<&str>) -> bool {
        self.waits.as_deref() == id
    }
}

impl Moved {
    /// The mark of this store.
    pub async fn read(store: &(impl Store + ?Sized)) -> Result<Option<Self>> {
        Self::of(store.get(NAMESPACE, KEY).await?.value)
    }
    /// The move that brought this store here, if one did.
    pub async fn arrived(store: &(impl Store + ?Sized)) -> Result<Option<String>> {
        let record = store.get(NAMESPACE, ARRIVED).await?;
        Ok(record.value.and_then(|id| id.as_str().map(str::to_owned)))
    }
    pub(crate) fn of(value: Option<serde_json::Value>) -> Result<Option<Self>> {
        let mark = value.map(serde_json::from_value).transpose();
        mark.map_err(|e| StoreError::Backend(format!("invalid mark of a move: {e}")))
    }
}

impl Commit {
    /// Close the store for every later change. This is a conflict if it is
    /// closed already.
    pub fn close(&mut self, mark: &Moved) -> &mut Self {
        self.put(NAMESPACE, KEY, json!(mark))
    }
    /// Let the store take changes again.
    pub fn reopen(&mut self) -> &mut Self {
        self.delete(NAMESPACE, KEY)
    }
    /// Note which move brought the store here.
    pub fn arrive(&mut self, id: &str) -> &mut Self {
        self.put(NAMESPACE, ARRIVED, json!(id))
    }
    /// Replace the record that had this revision.
    pub fn moves_of_new(&mut self, revision: u64, moves: &Moves) -> &mut Self {
        self.guard(NAMESPACE, MOVES, revision)
            .put(NAMESPACE, MOVES, json!(moves))
    }
    fn mark(&self) -> Option<&Option<serde_json::Value>> {
        let mut marks = self.changes.iter();
        let mark = marks.rfind(|(ns, key, _)| ns == NAMESPACE && key == KEY);
        mark.map(|(.., mark)| mark)
    }
    /// Whether the store is closed after this commit, if it changes that.
    pub fn closes(&self) -> Option<bool> {
        self.mark().map(Option::is_some)
    }
    /// What [`Store::moved_to`] gives after this commit, if it changes that.
    pub fn moves(&self) -> Result<Option<Option<Arc<str>>>> {
        let Some(mark) = self.mark() else {
            return Ok(None);
        };
        Ok(Some(Moved::of(mark.clone())?.map(|mark| mark.to.into())))
    }
    /// Check this against the mark of the store. The error has no address yet,
    /// because almost no commit needs it.
    pub(crate) fn admitted(&self, closed: bool) -> Result<()> {
        match (closed, self.closes()) {
            (false, None) | (true, Some(false)) => Ok(()),
            (false, Some(closes)) if closes => Ok(()),
            (_, Some(_)) => Err(StoreError::Conflict("the mark of a move".into())),
            (true, None) => match self.is_of_program() {
                true => Ok(()),
                false => Err(StoreError::Moved(String::new())),
            },
        }
    }
    /// Whether this changes nothing of the data.
    pub(crate) fn is_of_program(&self) -> bool {
        let mut names = self.changes.iter().map(|(ns, ..)| ns);
        let own = |ns: &String| PROGRAM.contains(&ns.as_str());
        names.all(own)
            && self.forgotten.iter().all(|(ns, _)| own(ns))
            && self.appends.is_empty()
            && self.purges.is_empty()
            && self.removals.is_empty()
            && self.marker_after.is_none()
    }
}

/// Whether an export leaves this record out, because it is about this store and
/// not about its data.
pub(crate) fn stays(namespace: &str) -> bool {
    [NAMESPACE, layout::NAMESPACE, "runtime.objects"].contains(&namespace)
}
/// The record of the mark, for a commit that needs its address.
pub(crate) const RECORD: (&str, &str) = (NAMESPACE, KEY);
