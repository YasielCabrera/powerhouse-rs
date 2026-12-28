//! Rows that the peer took and does not confirm. A TypeScript server stops a
//! document that it cannot apply, for all of its clients. What arrives for it
//! afterwards stays in the memory of the server, and until somebody repairs the
//! document there, the server confirms no later row of any other document.
//!
//! So the channel stops waiting for such a server. It remembers what it sent,
//! and sends it again only to another start of the server, which lost it.
use crate::{Channel, DeadLetter, quarantine::Cause};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

/// The type of a dead letter for a document that the peer holds back without
/// a reason, for example after a failure of another client.
const UNCONFIRMED: &str = "UNCONFIRMED";
/// More entries than this are joined for each document.
const MAX_ENTRIES: usize = 1024;

/// Rows of one document and scope that were sent together.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Taken {
    id: String,
    scope: String,
    /// The position of the last row.
    last: u64,
    /// The local events of the first and of the last row.
    from: u64,
    to: u64,
    rows: usize,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub(crate) struct Unconfirmed {
    /// The start of the peer that took the rows.
    revision: Option<String>,
    /// By the position of the first row.
    taken: BTreeMap<u64, Taken>,
    /// While the peer confirms less than this position, waiting has no end.
    pin: u64,
    /// The dead letters in the last answer of the peer: document and job.
    reports: BTreeSet<(String, String)>,
}
impl Unconfirmed {
    pub fn is_empty(&self) -> bool {
        self.pin == 0 && self.taken.is_empty() && self.reports.is_empty()
    }
    pub fn holds(&self, id: &str) -> bool {
        self.taken.values().any(|t| t.id == id)
    }
    pub fn documents(&self) -> impl Iterator<Item = &String> {
        self.taken.values().map(|t| &t.id)
    }
    pub fn rows(&self) -> usize {
        self.taken.values().map(|t| t.rows).sum()
    }
    pub fn forget(&mut self, id: &str) {
        self.taken.retain(|_, t| t.id != id);
    }
}

/// A TypeScript peer names a job after the envelope, and thus after the
/// position of its first row.
fn position(job: &str) -> Option<u64> {
    job.strip_prefix('e')?.parse().ok()
}

impl Channel {
    pub(crate) fn is_pinned(&self) -> bool {
        self.unconfirmed.pin > 0
    }
    /// The rows that wait for the peer, without those of a stopped document.
    pub(crate) fn unsettled(&self) -> usize {
        let taken = self.unconfirmed.taken.values();
        let open = taken.filter(|t| !self.rejected.contains_key(&t.id));
        self.outbox.len() + self.unsent + open.map(|t| t.rows).sum::<usize>()
    }
    /// The peer tells what it applied. A lower position than before means that
    /// it tries an earlier row again, and holds back all confirmations for it.
    pub(crate) fn confirm(&mut self, ordinal: u64) -> anyhow::Result<()> {
        self.ack(ordinal)?;
        let acknowledged = self.progress.acknowledged;
        let state = &mut self.unconfirmed;
        if ordinal < acknowledged {
            state.pin = state.pin.max(ordinal + 1);
        } else if ordinal >= state.pin {
            state.pin = 0;
        }
        let mut confirmed = BTreeMap::new();
        state.taken.retain(|_, t| {
            if t.last <= acknowledged {
                confirmed.insert(t.id.clone(), t.to);
            }
            t.last > acknowledged
        });
        for (id, to) in confirmed {
            if !self.unconfirmed.holds(&id) {
                self.accept_again(&id, to);
            }
        }
        Ok(())
    }
    /// Continue a document that the peer held back, after its last sent row.
    fn accept_again(&mut self, id: &str, to: u64) -> bool {
        let held = |r: &crate::quarantine::Rejection| r.cause == Cause::Unconfirmed;
        if !self.rejected.get(id).is_some_and(held) {
            return false;
        }
        if let Some(rejection) = self.rejected.remove(id) {
            self.forget_rejection(id, &rejection);
            // A document whose scopes changed meanwhile starts from its
            // beginning again.
            if let Some(scopes) = rejection.scopes
                && !self.visible.contains_key(id)
            {
                let mut visible = self.visible.as_ref().clone();
                visible.insert(id.to_owned(), scopes);
                self.show(visible);
            }
        }
        self.outbox.retain(|p| p.marker || p.id != id);
        self.catch_up.insert(id.to_owned(), to);
        true
    }
    /// An operator lets a document go that the peer held back without a reason.
    /// The channel waits for the peer once more.
    pub(crate) fn wait_again(&mut self, id: &str) -> bool {
        let last = self.unconfirmed.taken.values().rfind(|t| t.id == id);
        let to = last.map_or(0, |t| t.to);
        let found = self.accept_again(id, to);
        if found {
            self.unconfirmed.pin = 0;
        }
        found
    }
    /// The highest position to wait for. `sent` is the highest one that this
    /// exchange sent.
    pub(crate) fn awaited(&self, sent: u64) -> u64 {
        let open = |id: &String| !self.rejected.get(id).is_some_and(|r| !r.open);
        let queued = self.outbox.iter();
        let queued = queued
            .filter(|p| p.sent && !p.taken && p.ordinal <= sent && !self.is_rejected(&p.id))
            .map(|p| p.ordinal);
        let taken = self.unconfirmed.taken.values();
        let taken = taken
            .filter(|t| !self.is_pinned() && open(&t.id))
            .map(|t| t.last);
        queued.chain(taken).max().unwrap_or(0)
    }
    /// Remember the sent rows up to a position, so that they do not go out again.
    pub(crate) fn leave(&mut self, sent: u64, id: Option<&str>) {
        let mut run: Option<(u64, Taken)> = None;
        let mut runs = vec![];
        let rejected = &self.rejected;
        let refused = |id: &str| rejected.get(id).is_some_and(|r| r.stops());
        self.outbox.retain_mut(|p| {
            let chosen = id.map_or(!refused(&p.id), |id| p.id == id);
            if !p.sent || p.ordinal > sent || !chosen {
                return true;
            }
            if p.marker {
                p.taken = true;
                return true;
            }
            match &mut run {
                Some((_, last)) if last.id == p.id && last.scope == p.scope => {
                    (last.last, last.to) = (p.ordinal, p.source);
                    last.rows += 1;
                }
                _ => {
                    let next = Taken {
                        id: p.id.clone(),
                        scope: p.scope.clone(),
                        last: p.ordinal,
                        from: p.source,
                        to: p.source,
                        rows: 1,
                    };
                    runs.extend(run.replace((p.ordinal, next)));
                }
            }
            false
        });
        runs.extend(run);
        let taken = &mut self.unconfirmed.taken;
        for (first, entry) in runs {
            let full = taken.len() >= MAX_ENTRIES;
            let known = taken.values_mut().rfind(|t| full && t.id == entry.id);
            if let Some(known) = known {
                known.last = entry.last;
                known.from = known.from.min(entry.from);
                known.to = entry.to;
                known.rows += entry.rows;
            } else {
                taken.insert(first, entry);
            }
        }
    }
    /// The peer keeps these rows as a dead letter in its store, so it neither
    /// confirms them nor waits for them.
    pub(crate) fn drop_failed(&mut self, letter: &DeadLetter) {
        let Some(first) = position(&letter.job_id) else {
            return;
        };
        let same = |id: &str, scope: &String| {
            id == letter.document_id && letter.scopes.iter().any(|s| s == scope)
        };
        let known = |p: &&crate::queue::Pointer| {
            p.ordinal == first && p.sent && !p.marker && same(&p.id, &p.scope)
        };
        if self.outbox.iter().any(|p| known(&p)) {
            let mut left = letter.operation_count;
            self.outbox.retain(|p| {
                let failed =
                    left > 0 && p.sent && !p.marker && p.ordinal >= first && same(&p.id, &p.scope);
                left -= usize::from(failed);
                !failed
            });
        }
        let taken = &mut self.unconfirmed.taken;
        if taken.get(&first).is_some_and(|t| same(&t.id, &t.scope))
            && let Some(mut entry) = taken.remove(&first)
            && entry.rows > letter.operation_count
        {
            entry.rows -= letter.operation_count;
            taken.insert(first + 1, entry);
        }
    }
    /// The peer has stopped to confirm. Wait no longer, and name the document
    /// that it holds back, unless its reason is known.
    pub(crate) fn pin(&mut self) -> Option<DeadLetter> {
        let first = self.unconfirmed.taken.first_key_value();
        let markers = self.outbox.iter().filter(|p| p.taken);
        let marker = markers.map(|p| p.ordinal).min();
        let marker = marker.filter(|m| first.is_none_or(|(first, _)| m < first));
        let lowest = marker.or(first.map(|(first, _)| *first))?;
        self.unconfirmed.pin = lowest.max(self.progress.acknowledged + 1);
        if marker.is_some() {
            // The peer still erases a document. It stops no other one.
            return None;
        }
        let (first, entry) = first?;
        if self.rejected.contains_key(&entry.id) {
            return None;
        }
        let of = |t: &&Taken| t.id == entry.id;
        let held = || self.unconfirmed.taken.values().filter(of);
        let scopes: BTreeSet<_> = held().map(|t| t.scope.clone()).collect();
        Some(DeadLetter {
            document_id: entry.id.clone(),
            branch: self.filter.branch.clone(),
            scopes: scopes.into_iter().collect(),
            error: "the server received these operations and does not confirm them. \
                    It waits for earlier operations of this document, or it stopped the document \
                    after a failure of another client. The document continues by itself after \
                    a repair on the server"
                .into(),
            error_type: UNCONFIRMED.into(),
            job_id: format!("e{first}"),
            operation_count: held().map(|t| t.rows).sum(),
        })
    }
    /// Compare the dead letters of the peer with those of its last answer. The
    /// next exchange sends a document again that the peer does not report any
    /// more. The peer ignores the operations that it has.
    pub(crate) fn note_reports(&mut self, reported: &[DeadLetter]) {
        for (id, rejection) in &mut self.rejected {
            if !rejection.reported {
                continue;
            }
            let mut jobs = reported.iter().filter(|d| d.document_id == *id);
            match jobs.next() {
                None => rejection.reported = false,
                Some(first) if first.job_id != rejection.job => {
                    if !jobs.any(|d| d.job_id == rejection.job) {
                        rejection.job = first.job_id.clone();
                    }
                }
                Some(_) => (),
            }
        }
        let now = reported
            .iter()
            .map(|d| (d.document_id.clone(), d.job_id.clone()))
            .collect();
        let before = std::mem::replace(&mut self.unconfirmed.reports, now);
        for (id, job) in &before {
            if self
                .unconfirmed
                .reports
                .contains(&(id.clone(), job.clone()))
            {
                continue;
            }
            // Somebody repairs the row on the peer at the moment. It can wait
            // there for another failure of the same document.
            if let Some(first) = position(job).filter(|n| *n > self.progress.acknowledged) {
                self.unconfirmed.pin = self.unconfirmed.pin.max(first);
            }
            let kept = self.rejected.get(id).is_some_and(|r| r.job == *job)
                || self.quarantined.get(id).is_some_and(|q| q.job == *job);
            if !kept {
                self.dead_letters
                    .retain(|d| d.document_id != *id || d.job_id != *job);
            }
        }
    }
    /// Another start of the peer has lost what it did not apply.
    pub(crate) fn meet(&mut self, revision: Option<&String>) {
        if self.unconfirmed.revision.as_ref() != revision {
            self.send_taken_again();
            self.unconfirmed.revision = revision.cloned();
        }
    }
    pub(crate) fn send_taken_again(&mut self) {
        self.unconfirmed.pin = 0;
        for entry in std::mem::take(&mut self.unconfirmed.taken).into_values() {
            let queued = self.outbox.iter().filter(|p| !p.marker && p.id == entry.id);
            let first = queued.map(|p| p.source).chain([entry.from]).min();
            let after = first.unwrap_or(entry.from).saturating_sub(1);
            self.outbox.retain(|p| p.marker || p.id != entry.id);
            let from = self.catch_up.entry(entry.id).or_insert(after);
            *from = after.min(*from);
        }
        for pointer in self.outbox.iter_mut() {
            pointer.taken = false;
        }
        for rejection in self.rejected.values_mut() {
            if rejection.cause == Cause::Unconfirmed {
                rejection.cause = Cause::Refused;
                rejection.next_attempt = 0;
            }
        }
    }
}
