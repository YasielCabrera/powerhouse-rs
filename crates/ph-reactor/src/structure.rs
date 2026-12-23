//! Which events can change who reads a document or what belongs to a drive.
//! Most events change neither. A caller that remembers such an answer asks here
//! whether it still holds, so an ordinary edit costs one read for all callers.
use crate::{HEAD, Reactor};
use anyhow::Result;
use ph_policy::{GROUP_DOCUMENT_TYPE, reads_on_state};
use ph_store::Event;
use ph_wire::{AUTH, DocumentKey, GLOBAL, LOCAL};
use std::collections::BTreeMap;

const PAGE: u32 = 256;
/// Further behind, reading the events costs more than finding the answers again.
const MAX_BEHIND: u64 = 2048;

#[derive(Default)]
pub(crate) struct Structure {
    /// Every event up to here was looked at. None before the first call.
    scanned: Option<u64>,
    changed: u64,
}

/// The content of a document is in two scopes. Any other one can do more.
fn changes_structure(event: &Event) -> bool {
    !matches!(event.stream.scope.as_str(), GLOBAL | LOCAL)
        || event.payload["documentType"] == GROUP_DOCUMENT_TYPE
}

impl Reactor {
    /// The position of the last event, up to the current head, that can change
    /// who reads a document or what belongs to a drive. Call it before you read
    /// the documents. Doubt counts as such an event. A rebuilt document has no
    /// event, see `rebuilds`.
    pub async fn structure(&self) -> Result<u64> {
        // Read this before the lock. Otherwise all callers wait in one row
        // while each of them asks a busy store. This way one caller looks at
        // the new events, and those that waited for it have their answer.
        let head = self.store().head().await?;
        let reactor = self.clone();
        let look = async move { reactor.look(head).await };
        // A caller can stop in the middle, such as a poll over a slow
        // connection. It must not stop with the lock.
        #[cfg(not(target_arch = "wasm32"))]
        return tokio::spawn(look).await?;
        #[cfg(target_arch = "wasm32")]
        look.await
    }
    async fn look(&self, head: u64) -> Result<u64> {
        let store = self.store();
        let mut known = self.0.structure.lock().await;
        if known.scanned.is_some_and(|at| at >= head) {
            return Ok(known.changed);
        }
        let mut scanned = match known.scanned {
            Some(at) if head - at <= MAX_BEHIND => at,
            _ => {
                *known = Structure {
                    scanned: Some(head),
                    changed: head,
                };
                return Ok(head);
            }
        };
        while scanned < head {
            let page = store.feed(scanned, PAGE).await?;
            let mut changed = known.changed;
            let mut edited = BTreeMap::new();
            for event in &page {
                // A purge leaves out its own position and the purged events.
                if event.ordinal != scanned + 1 || changes_structure(event) {
                    changed = event.ordinal;
                } else {
                    let key = DocumentKey::new(&event.stream.document_id, &event.stream.branch);
                    edited.insert(key.storage_key(), event.ordinal);
                }
                scanned = event.ordinal;
            }
            if page.len() < PAGE as usize && scanned < head {
                (scanned, changed) = (head, head);
            }
            if changed < scanned
                && let Some(at) = self.last_conditional(edited).await?
            {
                changed = changed.max(at);
            }
            *known = Structure {
                scanned: Some(scanned),
                changed,
            };
        }
        Ok(known.changed)
    }
    /// The last of these edits whose document has a grant that depends on the
    /// content of the document.
    async fn last_conditional(&self, edited: BTreeMap<String, u64>) -> Result<Option<u64>> {
        let rules = self.config().replay;
        if !rules.auth_enforcement || !rules.auth_conditions {
            return Ok(None);
        }
        let mut last = None;
        for keys in edited.keys().collect::<Vec<_>>().chunks(64) {
            let keys: Vec<_> = keys.iter().map(|key| key.as_str()).collect();
            for entry in self.store().lookup(HEAD, &keys).await? {
                if reads_on_state(&entry.value["document"]["state"][AUTH]) {
                    last = last.max(edited.get(&entry.key).copied());
                }
            }
        }
        Ok(last)
    }
}
