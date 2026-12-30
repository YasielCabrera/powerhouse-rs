//! Documents whose signer nobody could check, because the service that knows
//! the accounts did not answer, and documents with a damaged record. Only these
//! documents wait, and the channel tries them again by itself: soon at first,
//! and then less often.
use crate::{
    Channel, Role, SyncManager, is_damage,
    moves::door,
    quarantine::{Unsaved, temporary},
};
use anyhow::Result;
use ph_reactor::{Answers, Questions, UnknownSigner};
use ph_rt::time::{Duration, SystemTime, UNIX_EPOCH};
use ph_wire::{Fault, parse_millis, timestamp};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
};
use tokio::sync::Notify;

/// The longest pause between two questions about a signer.
const MOST_SECONDS: i64 = 300;
/// The shortest one, in milliseconds.
const SHORTEST: i64 = 1000;
/// The most documents that one step tries, if few wait.
const DOCUMENTS: usize = 32;

/// The next question about the signer of a document that waits.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Unchecked {
    /// The same for all documents that wait for this signer. It is empty if the
    /// document waits for the repair of a record.
    signer: String,
    attempts: u32,
    next_attempt: i64,
}
impl Unchecked {
    fn new(signer: String, attempts: u32, now: i64) -> Self {
        let seconds = (1_i64 << attempts.saturating_sub(1).min(10)).min(MOST_SECONDS);
        Self {
            signer,
            attempts,
            next_attempt: now + seconds * SHORTEST,
        }
    }
    /// Whether it waits for an answer, and not for a repair.
    pub fn asks(&self) -> bool {
        !self.signer.is_empty()
    }
    /// `last` is what the document had before this failure.
    pub fn after(error: &anyhow::Error, last: Option<&Self>) -> Result<Option<Self>> {
        let damaged = ph_reactor::damage(error).is_some() || Fault::RECORD_DAMAGED.caused(error);
        let nobody = UnknownSigner {
            signer: String::new(),
            asked: true,
        };
        let unknown = error.downcast_ref().or(damaged.then_some(&nobody));
        let Some(UnknownSigner { signer, asked }) = unknown else {
            return Ok(None);
        };
        let last = last.filter(|last| last.signer == *signer);
        let attempts = last.map_or(0, |last| last.attempts);
        let (signer, now) = (signer.clone(), now()?);
        Ok(Some(match asked {
            true => Self::new(signer, attempts + 1, now),
            false => Self {
                signer,
                attempts,
                next_attempt: now,
            },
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
    /// The others come before this channel.
    fn put_off(&self, key: &str) -> Result<()> {
        let at = now()? + MOST_SECONDS * SHORTEST;
        if let Some(timer) = self.channels().get_mut(key) {
            timer.at = at;
        }
        Ok(())
    }
    fn first(&self) -> Option<(String, Role, String, i64)> {
        let channels = self.channels();
        let (key, timer) = channels.iter().min_by_key(|(_, timer)| timer.at)?;
        Some((key.clone(), timer.role, timer.id.clone(), timer.at))
    }
}

impl Channel {
    /// The signer that this document waits for.
    pub(crate) fn unknown_signer(&self, id: &str) -> Option<&str> {
        let unchecked = self.quarantined.get(id)?.unchecked.as_ref()?;
        Some(&unchecked.signer)
    }
    fn unchecked(&mut self) -> impl Iterator<Item = &mut Unchecked> {
        let waiting = self.quarantined.values_mut();
        waiting.filter_map(|entry| entry.unchecked.as_mut())
    }
    /// Ask about all signers at the next opportunity. The pauses after it go on
    /// from the last one, because a host can start often during an outage.
    pub(crate) fn ask_soon(&mut self) -> Result<()> {
        let now = now()?;
        for unchecked in self.unchecked() {
            unchecked.next_attempt = now;
        }
        Ok(())
    }
    /// The next pauses begin with the shortest one.
    pub(crate) fn forget_attempts(&mut self) {
        for unchecked in self.unchecked() {
            unchecked.attempts = 0;
        }
    }
    /// None of these documents is due again at once.
    fn pause(&mut self, ids: &[String]) -> Result<()> {
        let soonest = now()? + SHORTEST;
        for id in ids {
            let entry = self.quarantined.get_mut(id);
            if let Some(unchecked) = entry.and_then(|entry| entry.unchecked.as_mut()) {
                unchecked.next_attempt = unchecked.next_attempt.max(soonest);
            }
        }
        Ok(())
    }
    /// The documents whose time has come. The first one waits the longest.
    fn due(&self, most: usize) -> Result<Vec<String>> {
        let now = now()?;
        let waiting = self.quarantined.iter().filter_map(|(id, entry)| {
            let at = entry.unchecked.as_ref()?.next_attempt;
            (at <= now).then_some((at, id))
        });
        let mut waiting: Vec<_> = waiting.collect();
        waiting.sort();
        let waiting = waiting.into_iter().take(most);
        Ok(waiting.map(|(_, id)| id.clone()).collect())
    }
    /// One question is enough for all documents of a signer.
    fn note_answers(&mut self, answers: &Answers) -> Result<()> {
        let now = now()?;
        let mut attempts = BTreeMap::<String, u32>::new();
        for unchecked in self.unchecked() {
            let most = attempts.entry(unchecked.signer.clone()).or_default();
            *most = unchecked.attempts.max(*most);
        }
        for unchecked in self.unchecked() {
            match answers.is_silent(&unchecked.signer) {
                Some(true) => {
                    let signer = std::mem::take(&mut unchecked.signer);
                    let attempts = attempts.get(&signer).copied().unwrap_or_default();
                    *unchecked = Unchecked::new(signer, attempts + 1, now);
                }
                Some(false) => unchecked.next_attempt = now,
                None => {}
            }
        }
        Ok(())
    }
}

impl SyncManager {
    /// Ask about the signers of these documents. The channel does not have to
    /// be locked for it, because a service can take long to answer.
    pub(crate) async fn ask(&self, ch: &Channel, ids: &[String]) -> Result<Answers> {
        let mut questions = Questions::default();
        let (mut waited, mut others) = (vec![], vec![]);
        for id in ids {
            let Some(signer) = ch.unknown_signer(id) else {
                continue;
            };
            let (mut after, mut signers) = (None, Vec::<String>::new());
            // Rows before those of the signer can wait for another reason.
            while let Some((key, rows)) = self.next_part(ch, id, after.as_deref()).await? {
                for row in &rows {
                    let other = questions.add(&row.operation.action)?;
                    signers.extend(other.filter(|other| !signers.contains(other)));
                }
                if signers.iter().any(|other| other == signer) {
                    waited.push(signer.to_owned());
                    others.push(signers);
                    break;
                }
                after = Some(key);
            }
        }
        // First the signers that the documents wait for, so each step gives
        // every one of them an answer or a pause.
        let mut answers = Answers::default();
        self.reactor
            .ask(&waited, &mut questions, &mut answers)
            .await;
        // The rows run together. An answer about one signer helps only with the
        // answers about the others, which nobody keeps for the next step.
        let others = waited.iter().zip(others);
        let others = others.filter(|(signer, _)| answers.is_silent(signer) == Some(false));
        let others: Vec<_> = others.flat_map(|(_, signers)| signers).collect();
        self.reactor
            .ask(&others, &mut questions, &mut answers)
            .await;
        Ok(answers)
    }
    /// Try these documents again with the answers, and ask nobody.
    async fn retry_answered(
        &self,
        ch: &mut Channel,
        ids: &[String],
        answers: &Answers,
    ) -> Result<()> {
        ch.note_answers(answers)?;
        let mut unsaved = Unsaved::default();
        let work = async {
            // Then nobody asked about some of the signers.
            let away = answers.has_silence();
            for id in ids {
                let signer = ch.unknown_signer(id);
                if signer.is_some_and(|signer| !answers.is_silent(signer).unwrap_or(away)) {
                    let receipt = &mut Default::default();
                    self.release(ch, id, Some(answers), receipt, &mut unsaved)
                        .await?;
                }
            }
            if away {
                ch.pause(ids)?;
            }
            Ok(())
        };
        let done = work.await;
        unsaved.note();
        self.save_all(ch, unsaved, done).await
    }
    /// Ask again about the signers whose time has come, for a caller that has
    /// the channel for itself.
    pub(crate) async fn retry_due(&self, ch: &mut Channel) -> Result<()> {
        let ids = ch.due(usize::MAX)?;
        if ids.is_empty() {
            return Ok(());
        }
        let answers = self.ask(ch, &ids).await?;
        self.retry_answered(ch, &ids, &answers).await
    }
    /// Try some of the documents whose signer nobody could check, if it is time
    /// for it. Returns how many, or `None` if nothing is due. The host calls
    /// this again at [`SyncManager::next_retry`], and after
    /// [`SyncManager::retry_waits`]. The channel stays free for its peer while
    /// this waits for an answer.
    pub async fn retry_step(&self) -> Result<Option<usize>> {
        let Some((key, role, id, at)) = self.timers.first() else {
            return Ok(None);
        };
        if at > now()? {
            return Ok(None);
        }
        let result = async {
            let (_, Some(ch)) = self.maybe(role, &id).await? else {
                self.timers.forget(&key);
                return Ok::<_, anyhow::Error>(0);
            };
            let ids = ch.due(ch.group(DOCUMENTS))?;
            let answers = self.ask(&ch, &ids).await?;
            let _guard = self.lock(&key).await;
            let (_, Some(mut ch)) = self.maybe(role, &id).await? else {
                self.timers.forget(&key);
                return Ok(0);
            };
            if ids.is_empty() {
                // Something else moved the time.
                self.timers.note(&ch);
                return Ok(0);
            }
            let _entering = self.reactor.enter([door(&ch.drive)])?;
            self.retry_answered(&mut ch, &ids, &answers).await?;
            Ok(ids.len())
        };
        match result.await {
            Ok(tried) => return Ok(Some(tried)),
            // The process that changed the channel goes on with it.
            Err(error) if self.lost_race(&error) => self.timers.forget(&key),
            // After the repair it goes on without a new start.
            Err(error) if is_damage(&error) => {
                self.tell_damage(&error);
                self.timers.put_off(&key)?;
            }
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

#[cfg(test)]
mod tests {
    use super::*;
    use anyhow::anyhow;

    fn failure(signer: &str, asked: bool) -> anyhow::Error {
        let signer = signer.to_owned();
        anyhow!("away").context(UnknownSigner { signer, asked })
    }

    #[test]
    fn each_signer_begins_with_the_shortest_pause() -> Result<()> {
        let mut last = None;
        let mut next = |signer: &str, asked| -> Result<_> {
            let before = now()?;
            last = Unchecked::after(&failure(signer, asked), last.as_ref())?;
            let next = last.as_ref().expect("a signer without an answer");
            let pause = next.next_attempt - before;
            Ok((next.attempts, pause / 1000))
        };
        assert_eq!(next("a", true)?.0, 1);
        assert_eq!(next("a", true)?.0, 2);
        let (attempts, pause) = next("a", true)?;
        assert!(attempts == 3 && pause >= 4);
        // A turn without a question does not count.
        assert_eq!(next("a", false)?.0, 3);
        assert_eq!(next("b", true)?.0, 1);
        assert_eq!(Unchecked::new("a".into(), 99, 0).next_attempt, 300_000);
        Ok(())
    }

    #[test]
    fn an_outage_does_not_hide_a_refusal() -> Result<()> {
        let touch = serde_json::from_value(serde_json::json!({
            "id": "a", "name": "a", "collectionId": "drive.main.d",
            "filter": {"documentId": [], "scope": [], "branch": "main"},
            "sinceTimestampUtcMs": "0", "manifest": null,
        }))?;
        let mut channel = Channel::new(Role::Serve, &touch, Default::default())?;
        let mut add = |document: usize, error: String| {
            channel.add_letter(crate::DeadLetter {
                document_id: document.to_string(),
                branch: "main".into(),
                scopes: vec![],
                error_type: "UNCLASSIFIED".into(),
                error,
                job_id: document.to_string(),
                operation_count: 1,
            });
            channel.dead_letters.len()
        };
        let away = ph_wire::Fault::TRUST_UNAVAILABLE;
        for document in 0..150 {
            add(document, away.to_string());
        }
        assert_eq!(add(200, "refused".into()), 101);
        assert_eq!(add(201, away.to_string()), 101);
        Ok(())
    }
}
