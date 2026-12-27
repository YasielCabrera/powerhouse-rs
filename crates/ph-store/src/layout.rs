//! What a store says about its own form, after a migration that came later than
//! [`UNNOTED`]. The number of the form is in the clock of the store, and every
//! program compares it with its own.
//!
//! A quick migration is complete after its script. A slow one only prepares:
//! the new program reads both forms and writes the new one, and work beside the
//! requests converts the rest. Its name stays here until that is done.
use crate::{Commit, Result, Store, StoreError};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::BTreeSet;

pub(crate) const NAMESPACE: &str = "runtime.layout";
pub(crate) const KEY: &str = "store";
/// The last form whose stores do not have this record.
pub(crate) const UNNOTED: i64 = 6;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Layout {
    /// The lowest form that a program must know to use this store.
    pub reads: u32,
    /// The version of the program that brought the store to its form.
    pub program: String,
    /// The slow migrations that are not complete.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub slow: BTreeSet<String>,
    /// An earlier program that can use the store changed its data since then. So
    /// there can be new records in the old form.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub mixed: bool,
}

impl Layout {
    /// The record of this store with its revision.
    pub async fn read(store: &(impl Store + ?Sized)) -> Result<(u64, Option<Self>)> {
        let record = store.get(NAMESPACE, KEY).await?;
        Ok((record.revision, Self::of(record.value)?))
    }
    pub(crate) fn of(value: Option<Value>) -> Result<Option<Self>> {
        let layout = value.map(serde_json::from_value).transpose();
        layout.map_err(|e| StoreError::Backend(format!("invalid record of the form: {e}")))
    }
    /// Note that this slow migration is complete. False if an earlier program
    /// wrote in between. Then the work of `all` slow migrations has to begin
    /// again, because nobody knows which of them these records need.
    pub fn complete<'a>(&mut self, name: &str, all: impl IntoIterator<Item = &'a str>) -> bool {
        if std::mem::take(&mut self.mixed) {
            self.slow.extend(all.into_iter().map(str::to_owned));
            return false;
        }
        self.slow.remove(name);
        true
    }
}
impl Commit {
    /// Replace the record that had this revision.
    pub fn layout(&mut self, revision: u64, layout: &Layout) -> &mut Self {
        self.guard(NAMESPACE, KEY, revision)
            .put(NAMESPACE, KEY, json!(layout))
    }
}
