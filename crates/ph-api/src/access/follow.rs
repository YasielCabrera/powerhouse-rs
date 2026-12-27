//! The permissions in the memory of several servers with one store. A server
//! that changes a permission raises the topic `permissions` in the same commit
//! and names the documents. Every other server looks at the topic at the start
//! of each request, so a permission that is gone in the store is gone there.
use super::{
    Host, Permissions, Reach,
    stored::{DOCUMENTS, POLICY, Stored},
};
use anyhow::Result;
use ph_reactor::{CREATED, Guardian, PERMISSIONS, WeakReactor};
use ph_store::{Commit, Receipt, Store, changes};
use serde_json::json;
use std::{collections::BTreeSet, sync::Arc};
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
        }));
    }
}
impl Follower {
    fn known(&self) -> std::sync::MutexGuard<'_, Option<u64>> {
        self.known.lock().unwrap_or_else(|e| e.into_inner())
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
                .hidden()?
                .elsewhere
                .extend(elsewhere.iter().cloned());
            let current = host.stored_permissions(Reach::All).await?.1;
            self.permissions.install(current)?;
            self.permissions.hidden()?.elsewhere = elsewhere;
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
                .hidden()?
                .elsewhere
                .extend(created.iter().cloned());
            let mut rows = Stored::rows(store, &ids).await?;
            let mut live = self.permissions.edit()?;
            for id in &ids {
                live.set_permissions(id, rows.remove(*id));
            }
            drop(live);
            // Each of the others has its owner now.
            let mut hidden = self.permissions.hidden()?;
            for id in ids.iter().filter(|id| !created.contains(**id)) {
                hidden.elsewhere.remove(*id);
            }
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
            self.read(&host, known, revision).await?;
            *self.known() = Some(revision);
        }
        Ok(())
    }
    fn hide(&self, document: &str) -> Result<()> {
        let mut hidden = self.permissions.hidden()?;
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
}
