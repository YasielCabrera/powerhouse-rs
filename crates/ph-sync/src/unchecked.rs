//! Documents whose signer nobody could check, because the service that knows
//! the accounts did not answer. Only these documents wait, and the channel
//! tries them again by itself: soon at first, and then less often.
use crate::{
    Channel, Role, SyncManager,
    moves::door,
    quarantine::{Quarantine, temporary},
};
use anyhow::Result;
use ph_reactor::UnknownSigner;
use ph_rt::time::{Duration, SystemTime, UNIX_EPOCH};
use ph_store::Commit;
use ph_wire::{parse_millis, timestamp};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex, MutexGuard, PoisonError},
};
use tokio::sync::Notify;

/// The longest pause between two questions about a signer.
const MOST_SECONDS: i64 = 300;
/// The most documents that one step tries.
const DOCUMENTS: usize = 32;

/// The next question about the signer of a document that waits.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Unchecked {
    /// The same for all documents that wait for this signer.
    signer: String,
    attempts: u32,
    next_attempt: i64,
}
impl Unchecked {
    /// `last` is what the document had before this failure.
    pub fn after(error: &anyhow::Error, last: Option<&Self>) -> Result<Option<Self>> {
        let Some(UnknownSigner(signer)) = error.downcast_ref() else {
            return Ok(None);
        };
        let attempts = last.map_or(0, |last| last.attempts) + 1;
        let seconds = (1_i64 << (attempts - 1).min(10)).min(MOST_SECONDS);
        Ok(Some(Self {
            signer: signer.clone(),
            attempts,
            next_attempt: now()? + seconds * 1000,
        }))
    }
}
fn now() -> Result<i64> {
    parse_millis(&timestamp())
}

/// The channels of this process with such documents, and when each of them has
/// something to do.
#[derive(Clone, Default)]
pub(crate) struct Timers {
    channels: Arc<Mutex<BTreeMap<String, Timer>>>,
    news: Arc<Notify>,
}
struct Timer {
    role: Role,
    id: String,
    at: i64,
}
impl Timers {
    fn channels(&self) -> MutexGuard<'_, BTreeMap<String, Timer>> {
        self.channels.lock().unwrap_or_else(PoisonError::into_inner)
    }
    /// The channel was saved like this.
    pub fn note(&self, ch: &Channel) {
        let waiting = ch.quarantined.values();
        let times = waiting.filter_map(|entry| Some(entry.unchecked.as_ref()?.next_attempt));
        let mut channels = self.channels();
        let Some(at) = times.min() else {
            channels.remove(&ch.storage_key());
            return;
        };
        let (role, id) = (ch.role, ch.id.clone());
        let known = channels.insert(ch.storage_key(), Timer { role, id, at });
        if known.is_none_or(|known| at < known.at) {
            self.news.notify_one();
        }
    }
    pub fn forget(&self, key: &str) {
        self.channels().remove(key);
    }
    fn first(&self) -> Option<(String, Role, String, i64)> {
        let channels = self.channels();
        let (key, timer) = channels.iter().min_by_key(|(_, timer)| timer.at)?;
        Some((key.clone(), timer.role, timer.id.clone(), timer.at))
    }
}

impl Channel {
    fn signer(&self, id: &str) -> Option<String> {
        let unchecked = self.quarantined.get(id)?.unchecked.as_ref()?;
        Some(unchecked.signer.clone())
    }
    /// One question is enough for all documents of a signer. `id` just had its
    /// attempt. Returns whether there was no answer.
    fn share_answer(&mut self, signer: &str, id: &str) -> bool {
        let tried = self.quarantined.get(id);
        let tried = tried.and_then(|entry| entry.unchecked.clone());
        let tried = tried.filter(|unchecked| unchecked.signer == signer);
        let waiting = self.quarantined.values_mut();
        let waiting = waiting.filter_map(|entry| entry.unchecked.as_mut());
        for other in waiting.filter(|other| other.signer == signer) {
            match &tried {
                Some(tried) => other.clone_from(tried),
                None => other.next_attempt = 0,
            }
        }
        tried.is_some()
    }
}

impl SyncManager {
    /// Try these waiting documents again. Returns how many of them go on.
    pub(crate) async fn retry_each(&self, ch: &mut Channel, ids: Vec<String>) -> Result<usize> {
        let (mut count, mut silent) = (0, BTreeSet::new());
        for id in ids {
            let signer = ch.signer(&id);
            if signer.as_ref().is_some_and(|s| silent.contains(s)) {
                continue;
            }
            let done = self.release(ch, &id, &mut Default::default()).await?;
            count += usize::from(done);
            if let Some(signer) = signer
                && ch.share_answer(&signer, &id)
            {
                silent.insert(signer);
            }
        }
        Ok(count)
    }
    /// Ask again about the signers whose time has come. Returns the number of
    /// documents that waited for it.
    pub(crate) async fn retry_due(&self, ch: &mut Channel, most: usize) -> Result<usize> {
        let now = now()?;
        let due = |entry: &Quarantine| {
            let unchecked = entry.unchecked.as_ref();
            unchecked.is_some_and(|unchecked| unchecked.next_attempt <= now)
        };
        let waiting = ch.quarantined.iter().filter(|(_, entry)| due(entry));
        let ids: Vec<_> = waiting.map(|(id, _)| id.clone()).take(most).collect();
        if ids.is_empty() {
            return Ok(0);
        }
        let tried = ids.len();
        self.retry_each(ch, ids).await?;
        self.save(ch, Commit::default()).await?;
        Ok(tried)
    }
    /// Try some of the documents whose signer nobody could check, if it is time
    /// for it. Returns how many, or `None` if nothing is due. The host calls
    /// this again at [`SyncManager::next_retry`], and after
    /// [`SyncManager::retry_waits`].
    pub async fn retry_step(&self) -> Result<Option<usize>> {
        let Some((key, role, id, at)) = self.timers.first() else {
            return Ok(None);
        };
        if at > now()? {
            return Ok(None);
        }
        let _guard = self.lock(&key).await;
        let result = async {
            let (_, Some(mut ch)) = self.maybe(role, &id).await? else {
                self.timers.forget(&key);
                return Ok::<_, anyhow::Error>(0);
            };
            let _entering = self.reactor.enter([door(&ch.drive)])?;
            let tried = self.retry_due(&mut ch, DOCUMENTS).await?;
            if tried > 0 {
                return Ok(tried);
            }
            // Something else moved the time.
            self.timers.note(&ch);
            Ok(0)
        };
        match result.await {
            Ok(tried) => return Ok(Some(tried)),
            // The process that changed the channel goes on with it.
            Err(error) if self.lost_race(&error) => self.timers.forget(&key),
            Err(error) if temporary(&error) => return Err(error),
            Err(error) => {
                self.timers.forget(&key);
                tracing::error!(
                    id,
                    ?role,
                    "the channel waits, because its stored operations cannot be applied: {}",
                    ph_wire::reason(&error)
                );
            }
        }
        Ok(Some(0))
    }
    /// When [`SyncManager::retry_step`] has something to do.
    pub fn next_retry(&self) -> Option<SystemTime> {
        let (.., at) = self.timers.first()?;
        Some(UNIX_EPOCH + Duration::from_millis(u64::try_from(at).unwrap_or_default()))
    }
    /// Ends when a document has an earlier time than all others had.
    pub async fn retry_waits(&self) {
        self.timers.news.notified().await;
    }
}
