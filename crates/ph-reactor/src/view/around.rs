//! How a view reads the records of many documents. A list, a search or an
//! exchange goes on without a document that has a damaged one, because nobody
//! can tell what it shows or who may see it. The log has each of these records
//! once. A question about certain documents must not go on like this, because
//! its caller takes a missing one for one that does not exist.
use super::{View, unless_closed};
use crate::{
    Edge, HEAD,
    damage::parse,
    execution::Head,
    links::{INCOMING, Incoming, TYPES, incoming_key, type_prefix, typed_owners},
};
use anyhow::Result;
use ph_store::{Damage, Keys, StoreError, lookup_around};
use ph_wire::DocumentKey;
use serde::de::DeserializeOwned;
use serde_json::Value;
use std::collections::BTreeMap;

type Read<T> = std::result::Result<T, StoreError>;

impl View {
    /// The same view, but nothing leaves out a damaged document. It is an error.
    pub fn complete(mut self) -> Self {
        self.complete = true;
        self
    }
    pub(crate) fn leave_out(&self, damage: Damage) -> Read<()> {
        if self.complete {
            return Err(damage.into());
        }
        self.reactor.leave_out(&damage);
        Ok(())
    }
    /// The records with these keys and their revisions, without the missing.
    pub(crate) async fn found<T: DeserializeOwned>(
        &self,
        namespace: &str,
        keys: &[&str],
    ) -> Read<BTreeMap<String, (u64, T)>> {
        let read = |key: &str, revision, value| parse(namespace, key, revision, value);
        self.found_as(namespace, keys, read).await
    }
    /// The same for records that are mostly small, without the step over a
    /// value. Each answer needs many of them.
    pub(crate) async fn found_small<T: DeserializeOwned + Send>(
        &self,
        namespace: &str,
        keys: &[&str],
    ) -> Read<BTreeMap<String, (u64, T)>> {
        let (found, damaged) = self.found_around(namespace, keys).await?;
        for damage in damaged {
            self.leave_out(damage)?;
        }
        Ok(found)
    }
    /// The same for a caller that decides about the damaged ones.
    pub(crate) async fn found_around<T: DeserializeOwned + Send>(
        &self,
        namespace: &str,
        keys: &[&str],
    ) -> Read<(BTreeMap<String, (u64, T)>, Vec<Damage>)> {
        let (mut found, mut damaged) = (BTreeMap::new(), vec![]);
        for keys in keys.chunks(512) {
            let store = self.reactor.store().as_ref();
            let mut each = |key: &str, revision: u64, text: &str| {
                match serde_json::from_str(text) {
                    Ok(value) => drop(found.insert(key.to_owned(), (revision, value))),
                    Err(_) => damaged.push(Damage::new(namespace, key, revision)),
                };
            };
            store.lookup_text(namespace, keys, &mut each).await?;
        }
        Ok((found, damaged))
    }
    /// The same for records that `read` checks.
    pub(crate) async fn found_as<T>(
        &self,
        namespace: &str,
        keys: &[&str],
        read: impl Fn(&str, u64, Value) -> Read<T>,
    ) -> Read<BTreeMap<String, (u64, T)>> {
        let mut found = BTreeMap::new();
        for keys in keys.chunks(512) {
            let store = self.reactor.store().as_ref();
            let (rows, damaged) = lookup_around(store, namespace, keys).await?;
            for damage in damaged {
                self.leave_out(damage)?;
            }
            for row in rows {
                if let Some(value) = self.sound(read(&row.key, row.revision, row.value))? {
                    found.insert(row.key, (row.revision, value));
                }
            }
        }
        Ok(found)
    }
    /// The value of a record, unless it is damaged.
    pub(crate) fn sound<T>(&self, value: Read<T>) -> Read<Option<T>> {
        match value {
            Err(StoreError::Damaged(damage)) => self.leave_out(*damage).map(|()| None),
            value => value.map(Some),
        }
    }
    /// The same for the answer about one document. Nobody can tell either who
    /// may read a document that names a closed group.
    pub(crate) fn unless_unread<T>(&self, answer: Result<T>) -> Result<Option<T>> {
        let damage = answer.as_ref().err().and_then(crate::damage).cloned();
        match damage {
            Some(damage) => Ok(self.leave_out(damage).map(|()| None)?),
            None => unless_closed(answer),
        }
    }
    /// The answer about one document for somebody who may not see it. They hear
    /// no more about its damage than about the document.
    pub async fn unless_hidden<T>(
        &self,
        key: &DocumentKey,
        found: Result<Option<T>>,
    ) -> Result<Option<T>> {
        if let Err(error) = &found
            && crate::damage(error).is_some()
            && Box::pin(self.access(key))
                .await
                .is_ok_and(|scopes| scopes.is_empty())
        {
            return Ok(None);
        }
        found
    }
    /// The records in these short ranges. A damaged one has no value, because some
    /// callers need only the key.
    pub(crate) async fn ranges(
        &self,
        ranges: &[Keys<'_>],
    ) -> Read<Vec<Vec<(String, Option<Value>)>>> {
        let mut found = vec![vec![]; ranges.len()];
        for (ranges, found) in ranges.chunks(256).zip(found.chunks_mut(256)) {
            let store = self.reactor.store().as_ref();
            let mut each = |index: usize, row: ph_store::Entry| {
                found[index].push((row.key, Some(row.value)));
            };
            match store.visit_short(ranges, &mut each).await {
                Err(StoreError::Damaged(_)) => {}
                done => {
                    done?;
                    continue;
                }
            }
            for (range, found) in ranges.iter().zip(found) {
                found.clear();
                let mut after = None;
                loop {
                    // Every range here has the records with one prefix.
                    let after_now = after.as_deref();
                    let page =
                        self.reactor
                            .scan_sound(range.namespace, &range.start, after_now, 512);
                    let page = page.await?;
                    found.extend(page.damaged.into_iter().map(|row| (row.key, None)));
                    let rows = page.entries.into_iter();
                    found.extend(rows.map(|row| (row.key, Some(row.value))));
                    after = page.next;
                    if after.is_none() {
                        break;
                    }
                }
                found.sort_by(|(a, _), (b, _)| a.cmp(b));
            }
        }
        Ok(found)
    }

    /// The keys of the next documents of a branch, of one type if it is given.
    pub(crate) async fn typed_names(
        &self,
        branch: &str,
        document_type: Option<&str>,
        after: &mut Option<String>,
    ) -> Result<Vec<String>> {
        self.reactor.verify_profile().await?;
        let prefix = type_prefix(branch, document_type);
        let page = self
            .reactor
            .scan_sound(TYPES, &prefix, after.as_deref(), 64);
        let mut page = page.await?;
        *after = page.next.take();
        Ok(typed_owners(page)?.into_values().collect())
    }
    pub(super) async fn heads(&self, keys: &[DocumentKey]) -> Result<Vec<Head>> {
        let keys = self.permitted_keys(keys);
        let refs = keys.iter().map(String::as_str).collect::<Vec<_>>();
        self.reactor.verify_profile().await?;
        let read = |key: &str, revision, value| {
            super::checked(parse(HEAD, key, revision, value)?, key, revision)
        };
        let found = self.found_as(HEAD, &refs, read).await?;
        Ok(found.into_values().map(|(_, head)| head).collect())
    }
    /// Those of the added relationships that are still there, as they are now.
    pub(crate) async fn current_edges(
        &self,
        source: &DocumentKey,
        added: Vec<Edge>,
    ) -> Result<Vec<Edge>> {
        let key = |edge: &Edge| incoming_key(source, &edge.target_id, &edge.relationship_type);
        let keys: Vec<_> = added.iter().map(key).collect();
        let names: Vec<_> = keys.iter().map(String::as_str).collect();
        let found = self.found::<Incoming>(INCOMING, &names).await?;
        let edges = added.into_iter().zip(&keys).filter_map(|(edge, key)| {
            let now = found.get(key)?.1.edge.as_ref()?;
            (now.created_at == edge.created_at).then(|| now.clone())
        });
        Ok(edges.collect())
    }
}
