//! The permissions in the memory of several servers with one store. A server
//! that changes a permission raises the topic `permissions` in the same commit
//! and names the documents. Every other server looks at the topic at the start
//! of each request, so a permission that is gone in the store is gone there.
use super::{
    Host, Permissions, Reach,
    stored::{DOCUMENTS, POLICY, Stored, is_key},
};
use anyhow::Result;
use ph_reactor::{Audience, CREATED, Guardian, PERMISSIONS, WeakReactor};
use ph_store::{Commit, Receipt, Share, Store, changes};
use serde_json::json;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};
use tokio::sync::Mutex;

/// Commit a change of the permissions, and name its documents for the others.
pub(super) async fn commit(store: &dyn Store, batch: Commit) -> ph_store::Result<Receipt> {
    if store.shared().is_none() {
        return store.commit(batch).await;
    }
    let mut ids = Some(BTreeSet::new());
    for (namespace, key, _) in &batch.changes {
        match namespace.as_str() {
            // The rules for all documents.
            POLICY => ids = None,
            DOCUMENTS | CREATED => {
                ids = ids.map(|mut ids| {
                    ids.insert(key.clone());
                    ids
                });
            }
            _ => {}
        }
    }
    changes::commit(store, batch, &[(PERMISSIONS, json!(ids))]).await
}

struct Follower {
    /// The reactor holds this, so this must not keep the reactor alive.
    reactor: WeakReactor,
    permissions: Permissions,
    lock: Arc<Mutex<()>>,
    /// The last revision of the topic that `permissions` has. None before the
    /// first read.
    known: std::sync::Mutex<Option<u64>>,
    /// The documents that got their owner, with the revision of the topic. They
    /// are hidden until this server knows their parents too.
    owned: std::sync::Mutex<BTreeMap<String, u64>>,
}
impl Host {
    /// Hear from the reactor about the work of other processes, and of those
    /// that ended.
    pub(super) fn guard(&self) {
        self.reactor.guard_with(Arc::new(Follower {
            reactor: self.reactor.downgrade(),
            permissions: self.permissions.clone(),
            lock: self.policy_lock.clone(),
            known: Default::default(),
            owned: Default::default(),
        }));
    }
}
impl Follower {
    fn known(&self) -> std::sync::MutexGuard<'_, Option<u64>> {
        self.known.lock().unwrap_or_else(|e| e.into_inner())
    }
    fn owned(&self) -> std::sync::MutexGuard<'_, BTreeMap<String, u64>> {
        self.owned.lock().unwrap_or_else(|e| e.into_inner())
    }
    /// Keep the documents of `waiting` hidden until they are also `created`.
    fn await_parents(&self, waiting: BTreeSet<String>, revision: u64) {
        let waiting = waiting.into_iter().map(|id| (id, revision));
        self.owned().extend(waiting);
    }
    fn host(&self) -> Option<Host> {
        let reactor = self.reactor.upgrade()?;
        let permissions = self.permissions.clone();
        Some(Host::with(reactor, permissions, self.lock.clone()))
    }
    /// Read the documents that changed after `known`, or everything.
    async fn read(&self, host: &Host, known: Option<u64>, revision: u64) -> Result<()> {
        let store = host.reactor.store().as_ref();
        let missed = match known {
            Some(known) => changes::since(store, PERMISSIONS, revision, known).await?,
            None => None,
        };
        let ids = missed.and_then(|items| {
            let items = items.into_iter().map(serde_json::from_value);
            let items = items.collect::<Result<Option<Vec<BTreeSet<String>>>, _>>();
            items.ok().flatten()
        });
        let Some(ids) = ids else {
            let mut elsewhere = BTreeSet::new();
            loop {
                let after = elsewhere.last().map(String::as_str);
                let page = store.scan(CREATED, "", after, 256).await?;
                let done = page.len() < 256;
                elsewhere.extend(page.into_iter().map(|row| row.key));
                if done {
                    break;
                }
            }
            // Before the permissions, so that a document without one is hidden.
            self.permissions
                .edit_hidden(&elsewhere)?
                .elsewhere
                .extend(elsewhere.iter().cloned());
            let current = host.stored_permissions(Reach::All).await?.1;
            self.permissions.install(current)?;
            let mut owned = self.permissions.hidden()?.elsewhere.clone();
            owned.retain(|id| !elsewhere.contains(id));
            self.await_parents(owned, revision);
            return Ok(());
        };
        // Several commits can have changed the same document.
        let ids: BTreeSet<_> = ids.into_iter().flatten().collect();
        let ids: Vec<_> = ids.into_iter().collect();
        for ids in ids.chunks(256) {
            let ids: Vec<_> = ids.iter().map(String::as_str).collect();
            let created = store.lookup(CREATED, &ids).await?;
            let created: BTreeSet<_> = created.into_iter().map(|row| row.key).collect();
            self.permissions
                .edit_hidden(&created)?
                .elsewhere
                .extend(created.iter().cloned());
            let mut rows = Stored::rows(store, &ids).await?;
            let mut live = self.permissions.edit(&ids)?;
            for id in &ids {
                live.set_permissions(id, rows.remove(*id));
            }
            drop(live);
            // Each of the others has its owner now.
            let mut owned = self.permissions.hidden()?.elsewhere.clone();
            owned.retain(|id| ids.contains(&id.as_str()) && !created.contains(id));
            self.await_parents(owned, revision);
        }
        Ok(())
    }
}
#[async_trait::async_trait]
impl Guardian for Follower {
    async fn follow(&self, revision: u64) -> Result<()> {
        if self.known().is_some_and(|known| known >= revision) {
            return Ok(());
        }
        let Some(host) = self.host() else {
            return Ok(());
        };
        let _lock = self.lock.lock().await;
        let known = *self.known();
        if known.is_none_or(|known| known < revision) {
            let read = self.read(&host, known, revision);
            Share::needed().hold(read).await?;
            *self.known() = Some(revision);
        }
        Ok(())
    }
    fn show(&self, revision: u64) -> Result<()> {
        let mut owned = self.owned();
        if owned.is_empty() {
            return Ok(());
        }
        let shown = owned.iter().filter(|(_, since)| **since <= revision);
        let mut hidden = self.permissions.edit_hidden(shown.map(|(id, _)| id))?;
        owned.retain(|id, since| {
            let waits = *since > revision;
            if !waits {
                hidden.elsewhere.remove(id);
            }
            waits
        });
        Ok(())
    }
    fn hide(&self, document: &str) -> Result<()> {
        let mut hidden = self.permissions.edit_hidden([document])?;
        // The request that makes it here shows it.
        if !hidden.here.contains(document) {
            hidden.left.insert(document.into());
            if let Some(reactor) = self.reactor.upgrade() {
                reactor.hold(document);
            }
        }
        Ok(())
    }
    async fn adopt(&self, document: &str) -> Result<()> {
        let Some(host) = self.host() else {
            return Ok(());
        };
        // The request that makes it here goes on.
        if self.permissions.hidden()?.here.contains(document) {
            return Ok(());
        }
        host.apply_creation(document).await?;
        host.show_left(document)
    }
    fn audience(&self, document: &str) -> Option<Audience> {
        self.permissions.audience(document)
    }
    async fn erase(&self, document: &str, batch: &mut Commit) -> Result<()> {
        if let Some(host) = self.host()
            && is_key(document)
        {
            let row = host.reactor.store().get(DOCUMENTS, document).await?;
            // Also without a record, because somebody can grant a right now.
            batch.guard(DOCUMENTS, document, row.revision);
            if row.value.is_some() {
                batch.delete(DOCUMENTS, document);
            }
        }
        Ok(())
    }
    async fn erased(&self, document: &str) -> Result<()> {
        let Some(host) = self.host() else {
            return Ok(());
        };
        if host.reactor.store().shared().is_some() {
            return host.renew().await;
        }
        let _lock = self.lock.lock().await;
        self.permissions.set(document, None)
    }
}
