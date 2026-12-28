//! The signatures that this process checked a moment ago. A received operation
//! passes through two places that need the answer: the page of its peer and the
//! job of its document. Neither trusts the other. Each one asks here with the
//! complete content that the signature covers, so a changed operation is a new
//! question.
use crate::{Action, DocumentKey, Reactor, Row, admission::check_signature};
use anyhow::Result;
use ph_signing::SignatureError;
use sha2::{Digest, Sha256};
use std::{
    collections::HashMap,
    sync::{
        Mutex, MutexGuard, PoisonError,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
};

/// More answers than the largest push needs. Beyond it the answers are
/// forgotten. A server with little memory keeps fewer, and checks the others
/// of such a push again. Both numbers fill the table of the map.
const LIMIT: usize = if cfg!(target_arch = "wasm32") {
    56 * 1024
} else {
    112 * 1024
};
/// How many checks one task makes.
#[cfg(not(target_arch = "wasm32"))]
const CHUNK: usize = 16;

/// The person of a valid delegation, or why the signature is refused.
type Answer = Result<Option<String>, SignatureError>;
type Question = [u8; 32];
/// The person of a valid delegation, in little space. The answer for a refused
/// signature is not kept, because no job follows that asks again.
type Kept = Option<Box<str>>;

fn question(key: &DocumentKey, action: &Action) -> Option<Question> {
    let content = serde_json::to_vec(&(&key.document_id, &key.branch, action)).ok()?;
    Some(Sha256::digest(content).into())
}

#[derive(Default)]
pub(crate) struct Checked {
    answers: Mutex<HashMap<Question, Kept>>,
    made: AtomicU64,
}
impl Checked {
    fn answers(&self) -> MutexGuard<'_, HashMap<Question, Kept>> {
        self.answers.lock().unwrap_or_else(PoisonError::into_inner)
    }
    fn ask(&self, key: &DocumentKey, action: &Action) -> Answer {
        self.made.fetch_add(1, Relaxed);
        check_signature(key, action, None)
    }
    fn keep(&self, question: Question, answer: &Answer) {
        let Ok(person) = answer else {
            return;
        };
        let mut answers = self.answers();
        if answers.len() >= LIMIT {
            answers.clear();
        }
        answers.insert(question, person.as_deref().map(Into::into));
    }
}
fn answer(kept: Kept) -> Answer {
    Ok(kept.map(Into::into))
}

impl Reactor {
    /// How many signatures of received operations this process checked.
    pub fn signature_checks(&self) -> u64 {
        self.0.checked.made.load(Relaxed)
    }
    /// The answer for an operation of a peer, which the job of its document
    /// needs again.
    pub(crate) fn check_received(&self, key: &DocumentKey, action: &Action) -> Answer {
        let Some(question) = question(key, action) else {
            return self.0.checked.ask(key, action);
        };
        let known = self.0.checked.answers().get(&question).cloned();
        known.map(answer).unwrap_or_else(|| {
            let answer = self.0.checked.ask(key, action);
            self.0.checked.keep(question, &answer);
            answer
        })
    }
    /// The answer for the job, which is the last one that needs it.
    pub(crate) fn check_admitted(&self, key: &DocumentKey, action: &Action) -> Answer {
        let known = question(key, action).and_then(|question| {
            let mut answers = self.0.checked.answers();
            let known = answers.remove(&question);
            if answers.is_empty() {
                *answers = HashMap::new();
            }
            known
        });
        known
            .map(answer)
            .unwrap_or_else(|| self.0.checked.ask(key, action))
    }
    /// Check the signatures of a page on all executors. `verify_received` then
    /// has its answers. It still decides about each row.
    pub async fn check_page(&self, rows: &[&Row]) -> Result<()> {
        #[cfg(not(target_arch = "wasm32"))]
        {
            use futures::{TryStreamExt, stream::FuturesUnordered};
            // A page can be large, so only the tasks that run have a copy.
            let mut chunks = rows.chunks(CHUNK);
            let mut tasks = FuturesUnordered::new();
            loop {
                while tasks.len() < self.0.config.executors * 2 {
                    let Some(rows) = chunks.next() else {
                        break;
                    };
                    let copy = |row: &&Row| (row.context.key(), row.operation.action.clone());
                    let chunk: Vec<_> = rows.iter().map(copy).collect();
                    let reactor = self.clone();
                    tasks.push(self.compute(move || {
                        for (key, action) in &chunk {
                            if let Some(question) = question(key, action) {
                                let answer = reactor.0.checked.ask(key, action);
                                reactor.0.checked.keep(question, &answer);
                            }
                        }
                        Ok(())
                    }));
                }
                if tasks.try_next().await?.is_none() {
                    break;
                }
            }
        }
        #[cfg(target_arch = "wasm32")]
        let _ = rows;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_answers_of_the_largest_push_stay() {
        assert!(size_of::<(Question, Kept)>() <= 48);
        let checked = Checked::default();
        let question = |n: usize| {
            let mut question = [0; 32];
            question[..8].copy_from_slice(&n.to_le_bytes());
            question
        };
        for n in 0..100_000 {
            checked.keep(question(n), &Ok(None));
        }
        assert_eq!(checked.answers().len(), 100_000);
        for n in 100_000..200_000 {
            checked.keep(question(n), &Ok(Some("person".into())));
            assert!(checked.answers().len() <= LIMIT);
        }
        let code = ph_signing::RefusalCode::KeyMismatch;
        let refused = SignatureError::new("document", "action", code, "another key");
        checked.keep(question(7), &Err(refused));
        assert!(!checked.answers().contains_key(&question(7)));
        let last = checked.answers().remove(&question(199_999)).map(answer);
        assert_eq!(last, Some(Ok(Some("person".into()))));
    }
}
