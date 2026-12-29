//! What the peer of a channel knows about the erasures of this store.
//!
//! An erasure takes a position of the log and leaves no event there. So two
//! positions say which erasures a channel handled, and its record does not grow
//! with their number. Whether an erasure concerns the peer is decided once, when
//! the channel sees it for the first time.
use crate::{
    CREATED, Channel, DeadLetter, Hold, Role, SyncManager, quarantine::MARKER_REFUSED,
    queue::Pointer, undecided, visible::LOOKUP,
};
use anyhow::{Result, ensure};
use ph_reactor::{Erased, Erasures, Looked};
use ph_wire::{DOCUMENT, HoldReason};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

const PROTOCOL: &str = "document-purge";

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub(crate) struct Erasing {
    /// The peer knows each erasure up to here that concerns it, apart from the
    /// markers in `outbox`, `owed` and `marker_refusals`.
    pub told: u64,
    /// The channel looked at each erasure up to here.
    pub seen: u64,
    /// Those between the two that wait, because the peer cannot take them.
    pub held: usize,
    /// When the channel held one for the first time, in milliseconds since 1970.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub since: Option<i64>,
}
impl Erasing {
    fn note_hold(&mut self) -> Result<()> {
        if self.since.is_none() {
            self.since = Some(ph_wire::parse_millis(&ph_wire::timestamp())?);
        }
        Ok(())
    }
}

impl Channel {
    pub(crate) fn takes_markers(&self) -> bool {
        self.marker_versions().contains(&1)
    }
    fn marker_versions(&self) -> &[u32] {
        let peer = self.peer.as_ref();
        peer.and_then(|peer| peer.protocols.get(PROTOCOL))
            .map_or(&[], Vec::as_slice)
    }
    fn told(&self) -> u64 {
        self.erasures.map_or(0, |now| now.told)
    }
    /// How many documents wait for an update of the peer.
    pub fn held(&self) -> usize {
        // An earlier version has a hold for each erasure.
        let erased = |now: Erasing| now.held + self.marker_refusals.len() + self.missed().len();
        self.holds.len() + self.erasures.map_or(0, erased)
    }
    /// The markers that the peer missed and cannot take now.
    fn missed(&self) -> &BTreeSet<String> {
        const NONE: &BTreeSet<String> = &BTreeSet::new();
        if self.takes_markers() {
            NONE
        } else {
            &self.owed
        }
    }
    fn has_marker(&self, id: &str) -> bool {
        self.outbox.iter().any(|p| p.marker && p.id == id)
    }
    /// Whether the peer did not get the marker since this side offers it again.
    pub(crate) fn will_send_marker(&self, id: &str) -> bool {
        let queued = |p: &Pointer| p.marker && !p.sent && p.id == id;
        self.owed.contains(id) || self.outbox.iter().any(queued)
    }
    /// Whether the peer confirmed this erasure or did not have to hear of it.
    pub(crate) fn knows(&self, record: &Erased) -> bool {
        let id = &*record.id;
        !self.marker_refusals.contains(id)
            && (self.marker_acks.contains_key(id)
                || record.ordinal <= self.told() && !self.owed.contains(id) && !self.has_marker(id))
    }
    /// Whether the peer can have this erased document.
    pub(crate) fn had(&self, id: &str) -> bool {
        self.owed.contains(id)
            || self.visible.contains_key(id)
            || self.created.contains(id)
            || self.rejected.contains_key(id)
            || self.refused.contains(id)
            || self.holds.contains_key(id)
            || self.marker_refusals.contains(id)
            || self.has_marker(id)
    }
    /// Whether this kind of channel can carry the marker.
    fn carries(&self, record: &Erased) -> bool {
        let selected = &self.filter.document_id;
        self.filter.branch == "main"
            && record.source_peer.as_deref() != Some(&*self.storage_key())
            && (selected.is_empty() || selected.iter().any(|id| **id == *record.id))
    }
    /// The peer sent this erasure, so it needs no marker from here.
    pub(crate) fn learn_from_peer(&mut self, record: &Erased) {
        let id = &*record.id;
        self.owed.remove(id);
        self.marker_refusals.remove(id);
        if self.carries(record) {
            // Until the position is behind it.
            self.marker_acks.insert(id.to_owned(), record.ordinal);
        }
        self.count_again();
    }
    /// The peer has this erased document, so it has to hear of the erasure if
    /// it did not get the marker.
    fn learn_of_copy(&mut self, id: &str) {
        let told = self.marker_acks.contains_key(id) || self.marker_refusals.contains(id);
        if !told && !self.has_marker(id) {
            // An erasure behind the position is found again with this one.
            self.created.insert(id.to_owned());
            self.owed.insert(id.to_owned());
            self.count_again();
        }
    }
    /// What the peer knows about a document changed, and it can be one of the
    /// held ones.
    fn count_again(&mut self) {
        if let Some(now) = &mut self.erasures
            && now.held > 0
        {
            (now.seen, now.held) = (now.told, 0);
        }
        self.memo.markers = None;
    }
    /// The peer knows each erasure up to here, also if the markers in the queue
    /// come again.
    pub(crate) fn settled(&self) -> u64 {
        let markers = self.outbox.iter().filter(|p| p.marker && p.source > 0);
        let first = markers.map(|p| p.source - 1).min();
        first.map_or(self.told(), |first| first.min(self.told()))
    }
    /// A marker leaves the queue without a confirmation. `source` is the one of
    /// its pointer.
    pub(crate) fn tell_again(&mut self, source: u64, id: String) {
        match &mut self.erasures {
            Some(now) if source > 0 => now.told = now.told.min(source - 1),
            _ => {
                self.owed.insert(id);
            }
        }
    }
    /// Take all markers out of the queue. They come again.
    pub(crate) fn take_back_markers(&mut self) {
        let markers = self.outbox.iter().filter(|p| p.marker);
        let markers: Vec<_> = markers.map(|p| (p.source, p.id.clone())).collect();
        if markers.is_empty() {
            return;
        }
        for (source, id) in markers {
            self.tell_again(source, id);
        }
        self.outbox.retain(|p| !p.marker);
    }
    /// The peer announced something else, so maybe it takes other markers now.
    pub(crate) fn offer_markers_again(&mut self) {
        if self.takes_markers() {
            self.owed.append(&mut self.marker_refusals);
        }
        if let Some(now) = &mut self.erasures {
            (now.seen, now.held) = (now.told, 0);
        }
    }
    /// Hold the markers that the peer got and did not confirm, if it takes none
    /// now. Call this after its confirmation, which can come with the first
    /// request after it announced that.
    pub(crate) fn hold_markers(&mut self) {
        if self.takes_markers() {
            return;
        }
        let queued = self.outbox.iter().any(|p| p.marker);
        if queued {
            self.take_back_markers();
            self.memo.markers = None;
        }
        if let Some(now) = &mut self.erasures
            && (queued || now.held == 0)
        {
            // Count the held ones again.
            (now.seen, now.held) = (now.told, 0);
        }
    }
    /// The peer does not take this marker.
    pub(crate) fn add_marker_refusal(&mut self, id: String) -> Result<()> {
        if let Some(now) = &mut self.erasures {
            now.note_hold()?;
        }
        self.marker_acks.remove(&id);
        self.owed.remove(&id);
        if self.has_marker(&id) {
            self.outbox.retain(|p| !p.marker || p.id != id);
        }
        self.marker_refusals.insert(id);
        Ok(())
    }
    fn queue_marker(&mut self, record: &Erased, source: u64) -> Result<()> {
        let ordinal = (self.progress.allocated + 1).max(record.ordinal);
        ensure!(ordinal <= i32::MAX as u64, "ChannelOrdinalOverflowError");
        self.progress.allocated = ordinal;
        self.outbox.push_back(Pointer {
            marker: true,
            source,
            ordinal,
            id: record.id.to_string(),
            scope: DOCUMENT.into(),
            sent: false,
            taken: false,
            late: false,
        });
        Ok(())
    }
    /// Whether the letter says that the peer refused a marker from here. It
    /// stays, because the peer still has the document.
    fn is_peer_refusal(&self, letter: &DeadLetter) -> bool {
        letter.error_type == MARKER_REFUSED
            && self.role == Role::Request
            && self.marker_refusals.contains(&letter.document_id)
    }
    /// The document is erased here.
    pub(crate) fn drop_letters_of(&mut self, id: &str) {
        let mut letters = std::mem::take(&mut self.dead_letters);
        letters.retain(|d| d.document_id != id || self.is_peer_refusal(d));
        self.dead_letters = letters;
    }
    /// The documents that this state names for another reason than an erasure.
    fn named(&self) -> impl Iterator<Item = &String> {
        let letters = self.dead_letters.iter();
        let letters = letters.filter(|d| !self.is_peer_refusal(d));
        letters
            .map(|d| &d.document_id)
            .chain(self.catch_up.keys())
            .chain(&self.refused)
            .chain(self.rejected.keys())
            .chain(self.quarantined.keys())
            .chain(self.unconfirmed.documents())
    }
}

impl SyncManager {
    /// Whether the peer hears of this erasure also if it never had the document.
    fn announces(&self, ch: &Channel, record: &Erased) -> Result<bool> {
        // An app that has it from a server does not tell another one that never
        // had the document. That one can refuse it, and then the app holds it.
        let is_news = !self.follows(ch) || record.source_peer.is_none();
        if !is_news || !record.collections.contains(&ch.drive) {
            return Ok(false);
        }
        if ch.role != Role::Serve {
            return Ok(true);
        }
        let read = || self.access.read(&ch.owner, &record.id);
        Ok(!record.hidden && read().map_err(undecided)?)
    }
    pub(crate) fn relevant(&self, ch: &Channel, record: &Erased) -> Result<bool> {
        Ok(ch.carries(record) && (ch.had(&record.id) || self.announces(ch, record)?))
    }
    /// Those of these erasures that the peer has to hear of, in the order of the
    /// log. `rows` gets the number of the records that this looked for.
    pub(crate) async fn relevant_of<'a>(
        &self,
        ch: &Channel,
        records: Vec<&'a Erased>,
        rows: &mut usize,
    ) -> Result<Vec<&'a Erased>> {
        let mut unsure = BTreeMap::new();
        let mut found: Vec<&Erased> = vec![];
        for record in records {
            if !ch.carries(record) {
                continue;
            }
            if self.relevant(ch, record)? {
                found.push(record);
            } else {
                unsure.insert(ch.created_key(&record.id), record);
            }
        }
        *rows += unsure.len();
        let keys: Vec<_> = unsure.keys().map(String::as_str).collect();
        for keys in keys.chunks(LOOKUP) {
            for entry in self.reactor.store().lookup(CREATED, keys).await? {
                found.extend(unsure.get(&entry.key).copied());
            }
        }
        found.sort_by_key(|record| record.ordinal);
        Ok(found)
    }
    /// Look at the erasures since the last time, and queue what the peer can
    /// take. Markers have their own list, because a peer that comes after an
    /// erasure needs the marker too.
    pub(crate) async fn queue_markers(&self, ch: &mut Channel, looked: Looked) -> Result<()> {
        let takes = ch.takes_markers();
        if let Some(now) = ch.erasures
            && now.seen >= looked.erased
            && (now.told >= now.seen || !takes)
            && ch.owed.is_empty()
            && ch.named().next().is_none()
        {
            return Ok(());
        }
        let list = self.reactor.erasures(looked).await?;
        let mut now = ch.erasures.unwrap_or_else(|| {
            // An earlier version kept a hold for each erasure.
            let holds = std::mem::take(&mut ch.holds).into_iter();
            let (old, holds): (BTreeMap<_, _>, _) =
                holds.partition(|(_, hold)| hold.reason.protocol == PROTOCOL);
            ch.owed.extend(old.into_keys());
            ch.holds = holds;
            // Its confirmations have the position in the queue.
            for (id, ordinal) in &mut ch.marker_acks {
                *ordinal = list.get(id).map_or(*ordinal, |record| record.ordinal);
            }
            Erasing::default()
        });
        let end = now.seen.max(looked.through);
        let markers = ch.outbox.iter().filter(|p| p.marker);
        let queued: BTreeSet<_> = markers.map(|p| p.id.clone()).collect();
        // The peer missed these before, and maybe can take them now.
        let mut waiting = BTreeSet::new();
        for id in ch.owed.clone() {
            let Some(record) = list.get(&id).filter(|record| record.ordinal <= now.told) else {
                continue;
            };
            if queued.contains(&id) {
                continue;
            }
            if takes && ch.outbox.len() < self.max_buffered {
                ch.queue_marker(record, 0)?;
            } else {
                waiting.insert(id);
            }
        }
        let mut room = takes && ch.outbox.len() < self.max_buffered;
        let mut first = None;
        let from = if takes { now.told } else { now.seen };
        for records in list.between(from, end).chunks(LOOKUP) {
            let is_new = records.iter().any(|record| record.ordinal > now.seen);
            if takes && !room && !is_new {
                continue;
            }
            for record in self
                .relevant_of(ch, records.iter().collect(), &mut 0)
                .await?
            {
                let id = &*record.id;
                // The permissions of the document are gone, so another process
                // cannot tell that the peer of this server could read it.
                let clear = ch.role == Role::Request && self.announces(ch, record)?;
                if record.ordinal > now.seen && !clear && ch.had(id) {
                    ch.created.insert(id.to_owned());
                }
                if ch.marker_acks.contains_key(id)
                    || ch.marker_refusals.contains(id)
                    || queued.contains(id)
                {
                    continue;
                }
                if !takes {
                    first.get_or_insert(record.ordinal);
                    now.held += 1;
                } else if room && ch.outbox.len() >= self.max_buffered {
                    room = false;
                    now.told = record.ordinal.saturating_sub(1);
                } else if room {
                    ch.queue_marker(record, record.ordinal)?;
                }
            }
        }
        if room {
            now.told = end;
        } else if !takes && now.told == now.seen {
            // Nothing was held before.
            now.told = first.map_or(end, |at| at.saturating_sub(1));
        }
        if now.held > 0 || !takes && !waiting.is_empty() {
            now.note_hold()?;
        }
        now.seen = end;
        ch.erasures = Some(now);
        ch.owed = waiting;
        self.forget_erased(ch, &list, end).await
    }
    /// Remove what the channel keeps for documents that are erased.
    async fn forget_erased(&self, ch: &mut Channel, list: &Erasures, end: u64) -> Result<()> {
        let is_erased = |id: &&String| list.get(id).is_some_and(|record| record.ordinal <= end);
        let erased: BTreeSet<_> = ch.named().filter(is_erased).cloned().collect();
        for id in &erased {
            ch.drop_letters_of(id);
            ch.catch_up.remove(id);
            ch.refused.remove(id);
            ch.rejected.remove(id);
            ch.unconfirmed.forget(id);
            if ch.quarantined.remove(id).is_some() {
                self.discard(ch, id).await?;
            }
        }
        Ok(())
    }
    /// The peer sent operations of a document that is erased here. An app passed
    /// the erasure if it did not know that this server has the document.
    pub(crate) async fn note_copy(&self, ch: &mut Channel, id: &str) -> Result<()> {
        if !self.follows(ch) {
            return Ok(());
        }
        let looked = self.reactor.structure().await?;
        let list = self.reactor.erasures(looked).await?;
        if list.get(id).is_some_and(|record| ch.carries(record)) {
            ch.learn_of_copy(id);
        }
        Ok(())
    }
    /// The peer does not take these markers. It can only refuse what it got.
    pub(crate) async fn note_refusals(&self, ch: &mut Channel, ids: Vec<String>) -> Result<()> {
        if ids.is_empty() {
            return Ok(());
        }
        let list = self
            .reactor
            .erasures(self.reactor.structure().await?)
            .await?;
        for id in ids {
            let told = list.get(&id).filter(|record| record.ordinal <= ch.told());
            let told = told.filter(|_| ch.takes_markers()).into_iter().collect();
            if ch.marker_acks.contains_key(&id)
                || ch.has_marker(&id)
                || !self.relevant_of(ch, told, &mut 0).await?.is_empty()
            {
                ch.add_marker_refusal(id)?;
            }
        }
        Ok(())
    }
    /// The documents of this channel that wait for an update of the peer. The
    /// channel only counts the erased ones, so this looks for them.
    pub async fn holds_of(&self, ch: &Channel) -> Result<Vec<Hold>> {
        self.some_holds_of(ch, usize::MAX).await
    }
    /// The same, but no more than this number. It stops to look for others.
    pub async fn some_holds_of(&self, ch: &Channel, limit: usize) -> Result<Vec<Hold>> {
        let mut holds = ch.holds.clone();
        if let Some(now) = ch.erasures
            && ch.held() > holds.len()
        {
            let list = self
                .reactor
                .erasures(self.reactor.structure().await?)
                .await?;
            // Without held ones, those between the two only wait for room.
            let end = if now.held > 0 { now.seen } else { now.told };
            let named = ch.marker_refusals.iter().chain(ch.missed());
            let mut waiting: Vec<_> = named.filter_map(|id| list.get(id)).collect();
            for records in list.between(now.told, end).chunks(LOOKUP) {
                if waiting.len() >= limit {
                    break;
                }
                let records = records.iter().filter(|record| !ch.knows(record));
                let records = records.collect();
                waiting.append(&mut self.relevant_of(ch, records, &mut 0).await?);
            }
            for record in waiting.into_iter().take(limit) {
                let held_at = record.at.max(now.since.unwrap_or(record.at));
                let hold = Hold {
                    remote_name: ch.name.clone(),
                    document_id: record.id.to_string(),
                    branch: "main".into(),
                    reason: HoldReason {
                        protocol: PROTOCOL.into(),
                        version: 1,
                        peer_supports: ch.marker_versions().to_vec(),
                    },
                    held_at_utc_ms: ph_wire::millis_iso(held_at)?,
                };
                holds.insert(record.id.to_string(), hold);
            }
        }
        Ok(holds.into_values().take(limit).collect())
    }
    /// Whether the peer did not confirm an erasure after this time, as in
    /// `marker_pending`. `rows` gets the number of the records that this looked
    /// for.
    pub(crate) async fn awaits_marker(
        &self,
        ch: &Channel,
        since: i64,
        rows: &mut usize,
    ) -> Result<bool> {
        let list = self
            .reactor
            .erasures(self.reactor.structure().await?)
            .await?;
        let markers = ch.outbox.iter().filter(|p| p.marker).map(|p| &p.id);
        let mut open = markers
            .chain(&ch.owed)
            .chain(&ch.marker_refusals)
            .filter_map(|id| list.get(id));
        if open.any(|record| record.at > since) {
            return Ok(true);
        }
        let later = list.between(ch.told(), u64::MAX).iter();
        let later = later.filter(|record| record.at > since && !ch.knows(record));
        let later = later.collect();
        Ok(!self.relevant_of(ch, later, rows).await?.is_empty())
    }
}
