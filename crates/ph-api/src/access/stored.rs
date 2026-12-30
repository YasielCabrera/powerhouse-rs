//! The permissions in the store: one record for the settings of the last start
//! and one for each document. A change then costs the same on a server with
//! many documents.
use anyhow::{Context, Result, ensure};
use ph_identity::{Authorization, DocumentPermissions};
use ph_store::{Commit, Store};
use serde_json::{Value, json};
use std::collections::BTreeMap;

pub(super) const POLICY: &str = "switchboard.authorization";
const CURRENT: &str = "current";
/// The key is the ID of the document.
pub(super) const DOCUMENTS: &str = "switchboard.permissions";
/// Only the settings record of this layout has this field. An earlier version
/// refuses a field that it does not know, so it cannot start without the
/// permissions and show protected documents to everyone.
const LAYOUT: &str = "documentsIn";

/// Whether a conflict at this place is about the permissions.
pub(super) fn is_policy(place: &str) -> bool {
    let namespace = place.split('/').next();
    namespace.is_some_and(|name| name == POLICY || name == DOCUMENTS)
}

/// The records that a change of this document reads.
pub(super) fn names(id: &str) -> [(&str, &str); 2] {
    [(POLICY, CURRENT), (DOCUMENTS, id)]
}
/// Whether this commit changes the settings for all documents.
pub(super) fn has_settings(batch: &Commit) -> bool {
    batch.changes.iter().any(|change| change.0 == POLICY)
}

/// Whether the store can have permissions for this ID.
pub(super) fn is_key(id: &str) -> bool {
    !id.is_empty() && id.len() <= 2048 && !id.contains('\0')
}
/// The error about the stored permissions of a document.
pub(super) fn invalid(id: &str) -> String {
    format!("invalid permissions of {id}")
}

/// The stored permissions of this document.
pub(super) fn parse(id: &str, value: Value) -> Result<DocumentPermissions> {
    serde_json::from_value(value).with_context(|| invalid(id))
}

/// Which documents a change reads.
#[derive(Clone, Copy)]
pub(super) enum Reach<'a> {
    /// Only the settings for all documents.
    Settings,
    Document(&'a str),
    All,
}

/// Permissions as the store has them, and the revisions that they had.
pub(super) struct Stored {
    revision: u64,
    /// The settings of the last start. None if no server used the store yet.
    pub settings: Option<Authorization>,
    rows: BTreeMap<String, (u64, Option<DocumentPermissions>)>,
    /// An earlier version kept the permissions of all documents in one record.
    single: bool,
}

impl Stored {
    pub async fn read(store: &dyn Store, reach: Reach<'_>) -> Result<Self> {
        let record = store.get(POLICY, CURRENT).await?;
        let mut stored = Self {
            revision: record.revision,
            settings: None,
            rows: BTreeMap::new(),
            single: false,
        };
        if let Some(mut value) = record.value {
            let fields = value.as_object_mut().context("invalid access settings")?;
            match fields.remove(LAYOUT) {
                Some(place) => {
                    ensure!(place == DOCUMENTS, "unknown place of the permissions");
                    fields.insert("documents".into(), json!({}));
                }
                None => stored.single = true,
            }
            let mut settings: Authorization = serde_json::from_value(value)?;
            // The one record could have any text as an ID. No document has
            // such an ID, so nobody can use these permissions.
            let ids = settings.permission_rows().map(|(id, _)| id);
            for id in ids
                .filter(|id| !is_key(id))
                .map(str::to_owned)
                .collect::<Vec<_>>()
            {
                tracing::warn!("removed permissions for the invalid ID {id:?}");
                settings.set_permissions(&id, None);
            }
            stored.settings = Some(settings);
        }
        if stored.single {
            return Ok(stored);
        }
        match reach {
            Reach::Settings => {}
            Reach::Document(id) => {
                let row = store.get(DOCUMENTS, id).await?;
                stored.add(id.into(), row.revision, row.value)?;
            }
            Reach::All => {
                let mut after = None;
                loop {
                    let page = store.scan(DOCUMENTS, "", after.as_deref(), 512).await?;
                    let done = page.len() < 512;
                    after = page.last().map(|row| row.key.clone());
                    for row in page {
                        stored.add(row.key, row.revision, Some(row.value))?;
                    }
                    if done {
                        break;
                    }
                }
            }
        }
        Ok(stored)
    }
    /// The present permissions of these documents.
    pub async fn rows(
        store: &dyn Store,
        ids: &[&str],
    ) -> Result<BTreeMap<String, DocumentPermissions>> {
        let rows = store.lookup(DOCUMENTS, ids).await?.into_iter();
        rows.map(|row| {
            let permissions = parse(&row.key, row.value)?;
            Ok((row.key, permissions))
        })
        .collect()
    }
    fn add(&mut self, id: String, revision: u64, value: Option<Value>) -> Result<()> {
        let row = value.map(serde_json::from_value).transpose();
        let row = row.with_context(|| invalid(&id))?;
        self.rows.insert(id, (revision, row));
        Ok(())
    }
    /// The permissions that were read, under the stored settings or else these.
    pub fn permissions(&self, settings: &Authorization) -> Authorization {
        let mut all = self.settings.clone().unwrap_or_else(|| settings.clone());
        for (id, (_, row)) in &self.rows {
            if let Some(row) = row {
                all.set_permissions(id, Some(row.clone()));
            }
        }
        all
    }
    /// The rows that this commit changes, as they were.
    pub fn changed_by(&self, batch: &Commit) -> BTreeMap<String, Option<DocumentPermissions>> {
        let ids = batch.changes.iter().filter(|change| change.0 == DOCUMENTS);
        let old = |id: &String| match &self.settings {
            Some(settings) if self.single => settings.permissions(id).cloned(),
            _ => self.rows.get(id).and_then(|row| row.1.clone()),
        };
        ids.map(|(_, id, _)| (id.clone(), old(id))).collect()
    }
    /// Store what differs from `next`. The commit fails if another process
    /// changed the settings or one of these documents in the meantime.
    pub async fn save(
        &self,
        store: &dyn Store,
        next: &Authorization,
        batch: &mut Commit,
    ) -> Result<()> {
        batch.guard(POLICY, CURRENT, self.revision);
        let settings = next.rules();
        let known = !self.single && self.settings.as_ref() == Some(&settings);
        if !known {
            let mut value = json!(settings);
            let fields = value.as_object_mut().context("invalid access settings")?;
            fields.remove("documents");
            fields.insert(LAYOUT.into(), json!(DOCUMENTS));
            batch.put(POLICY, CURRENT, value);
        }
        for (id, (revision, row)) in &self.rows {
            if row.is_some() && next.permissions(id).is_none() {
                batch.guard(DOCUMENTS, id, *revision).delete(DOCUMENTS, id);
            }
        }
        for (id, row) in next.permission_rows() {
            let revision = match self.rows.get(id) {
                Some((_, Some(old))) if old == row => continue,
                Some((revision, _)) => *revision,
                // Removed permissions leave their revision behind.
                None => store.get(DOCUMENTS, id).await?.revision,
            };
            batch
                .guard(DOCUMENTS, id, revision)
                .put(DOCUMENTS, id, json!(row));
        }
        Ok(())
    }
    /// Whether a change of one document needs only the record of that one.
    pub fn is_partial(&self) -> bool {
        self.settings.is_some() && !self.single
    }
}
