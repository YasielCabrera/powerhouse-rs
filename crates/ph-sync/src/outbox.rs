use crate::{
    Channel, Envelope, Hold, PAGE_BYTES, Role, Row, STATE, SyncManager, Unrepaired,
    erasures::Erasing,
    page_within,
    queue::Pointer,
    undecided,
    visible::{Visible, Walk},
};
use anyhow::{Context, Result, ensure};
use ph_reactor::{DocumentKey, event_row, is_replay, may_send};
use ph_store::StoreError;
use ph_wire::HoldReason;
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    io,
    sync::{Arc, Mutex, PoisonError},
};

/// The most operations that a poll keeps between the search and the answer.
const KEPT: usize = 32;
/// The most bytes of them, as JSON.
const KEPT_BYTES: usize = 1 << 20;

/// Operations that this poll found and did not send yet.
#[derive(Default)]
struct Fresh(BTreeMap<u64, ph_store::Event>);
impl Fresh {
    fn keep(&mut self, events: Vec<ph_store::Event>) {
        let mut room = Room(KEPT_BYTES);
        let fits = |event: &ph_store::Event| serde_json::to_writer(&mut room, &event.payload);
        if events.len() <= KEPT && events.iter().map(fits).all(|fits| fits.is_ok()) {
            self.0 = events.into_iter().map(|e| (e.ordinal, e)).collect();
        }
    }
}
/// Counts a text, and fails as soon as it is too long.
struct Room(usize);
impl io::Write for Room {
    fn write(&mut self, part: &[u8]) -> io::Result<usize> {
        let rest = self.0.checked_sub(part.len());
        self.0 = rest.ok_or(io::ErrorKind::FileTooLarge)?;
        Ok(part.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl Channel {
    /// Whether this event goes to the peer.
    pub(crate) fn sends(&self, event: &ph_store::Event) -> Result<bool> {
        // A replay repeats an operation from an earlier event, which this
        // channel has already handled. Peers order operations themselves and
        // drop known ids. Without this check one late edit resends the whole
        // tail to every peer. A permission change or a reset scans from zero,
        // so it still meets the first event of each operation.
        let echo = event.source_peer.as_deref() == Some(&self.storage_key())
            && event.ordinal > self.opened_at;
        if is_replay(event) || echo {
            return Ok(false);
        }
        let Some(allowed) = self.visible.get(&event.stream.document_id) else {
            return Ok(false);
        };
        if event.stream.branch != self.filter.branch
            || (!self.filter.scope.is_empty() && !self.filter.scope.contains(&event.stream.scope))
        {
            return Ok(false);
        }
        let operation = event_row(event)?.operation;
        if let Some(since) = self.since
            && !self.was_held.contains(&event.stream.document_id)
            && ph_wire::parse_millis(&operation.timestamp_utc_ms)? < since
        {
            return Ok(false);
        }
        Ok(may_send(allowed, &operation))
    }
}
impl SyncManager {
    async fn visibility(&self, ch: &mut Channel) -> Result<(Visible, Walk)> {
        let mut view = self.reactor.view(ch.owner.clone());
        let unsure = Arc::new(Mutex::new(BTreeMap::new()));
        if ch.role == Role::Serve {
            let (permissions, unsure) = (self.access.clone(), unsure.clone());
            view = view.with_permissions(move |actor, id| {
                permissions.read(actor, id).unwrap_or_else(|error| {
                    let mut unsure = unsure.lock().unwrap_or_else(PoisonError::into_inner);
                    unsure.insert(id.to_owned(), error);
                    false
                })
            });
        }
        let branch = &ch.filter.branch;
        let selected: BTreeSet<_> = ch.filter.document_id.iter().collect();
        let mut visited = BTreeSet::new();
        let mut queue = VecDeque::from([ch.drive.clone()]);
        // A filtered requester might have no parent state, but still owns
        // pending edits to the explicitly selected documents.
        if ch.role == Role::Request {
            queue.extend(ch.filter.document_id.clone());
        }
        let mut previous = ch.visible.keys();
        let mut result = BTreeMap::new();
        let (mut groups, mut damaged) = (false, false);
        let mut deleted = BTreeSet::new();
        let mut retained = BTreeSet::new();
        // Expand the reachable graph first. Previously visible documents
        // outside that graph can send their final deletion, never a new
        // subtree or subsequent edits to a merely unlinked file.
        loop {
            let previous_only = queue.is_empty();
            let mut keys = Vec::new();
            while keys.len() < 64 {
                let next = if previous_only {
                    previous.next().cloned()
                } else {
                    queue.pop_front()
                };
                let Some(id) = next else {
                    break;
                };
                if visited.insert(id.clone()) {
                    keys.push(DocumentKey::new(id, branch));
                }
            }
            if keys.is_empty() {
                if previous_only {
                    break;
                }
                continue;
            }
            for (key, doc) in view.replication_bases(&keys).await? {
                let id = key.document_id;
                groups |= doc.closed || doc.group;
                if doc.leads {
                    // Nobody knows what is still below it. A document that falls
                    // out of the channel would never hear of its erasure.
                    return Err(Unrepaired::error(format!("the record of {id} is damaged")));
                }
                damaged |= doc.damaged;
                // Nobody can tell the state of a closed group.
                if doc.deleted || doc.closed {
                    deleted.insert(id.clone());
                }
                // Only the damaged document told that it names this group.
                let unnamed = previous_only && damaged && doc.group && !doc.deleted;
                if doc.closed || doc.damaged || self.is_unreadable(&id) || unnamed {
                    // Nothing of it is sent now. The peer can still wait for
                    // its deletion, and no other document leads there. Once
                    // somebody can read it, the peer gets all of it again.
                    if ch.visible.contains_key(&id) && !ch.is_rejected(&id) {
                        result.insert(id, BTreeSet::new());
                    }
                    if !previous_only {
                        queue.extend(doc.members);
                    }
                    continue;
                }
                if doc.scopes.is_empty() {
                    continue;
                }
                if previous_only {
                    if !doc.deleted {
                        continue;
                    }
                } else {
                    queue.extend(doc.members);
                }
                if !selected.is_empty() && !selected.contains(&id) || ch.is_rejected(&id) {
                    continue;
                }
                let reason = match &ch.peer {
                    Some(peer) => peer.held(&doc.protocols),
                    None => Some(HoldReason {
                        protocol: "base-reducer".into(),
                        version: 3,
                        peer_supports: vec![1, 2],
                    }),
                };
                if let Some(reason) = reason.or_else(|| {
                    ch.refused.contains(&id).then(|| HoldReason {
                        protocol: "base-reducer".into(),
                        version: 3,
                        peer_supports: vec![],
                    })
                }) {
                    retained.insert(id.clone());
                    if ch.since.is_some() {
                        ch.was_held.insert(id.clone());
                    }
                    ch.holds.entry(id.clone()).or_insert_with(|| Hold {
                        remote_name: ch.name.clone(),
                        document_id: id.clone(),
                        branch: branch.clone(),
                        reason,
                        held_at_utc_ms: ph_wire::timestamp(),
                    });
                    continue;
                }
                if doc.transferable {
                    result.insert(id, doc.scopes);
                }
            }
        }
        let unsure = std::mem::take(&mut *unsure.lock().unwrap_or_else(PoisonError::into_inner));
        let mut unsure = unsure.into_iter();
        if let Some((_, error)) = unsure.find(|(id, _)| ch.visible.contains_key(id)) {
            return Err(undecided(error));
        }
        for id in ch.holds.keys().filter(|id| !retained.contains(*id)) {
            ch.owed.insert(id.clone());
        }
        ch.holds.retain(|key, _| retained.contains(key));
        let others = visited.into_iter().filter(|id| !result.contains_key(id));
        let others = others.collect();
        ch.memo.deleted = Arc::new(deleted);
        Ok((result, Walk { others, groups }))
    }
    fn queue_event(&self, ch: &mut Channel, event: &ph_store::Event, late: bool) -> Result<()> {
        if !ch.sends(event)? {
            return Ok(());
        }
        // Backfilled history can predate already emitted rows. Allocate
        // fresh channel positions without changing the signed operation.
        let next = event.ordinal.max(ch.progress.allocated + 1);
        ensure!(next <= i32::MAX as u64, "ChannelOrdinalOverflowError");
        ch.progress.allocated = next;
        ch.outbox.push_back(Pointer {
            marker: false,
            source: event.ordinal,
            ordinal: next,
            id: event.stream.document_id.clone(),
            scope: event.stream.scope.clone(),
            sent: false,
            taken: false,
            late,
        });
        Ok(())
    }

    /// Queue the next operations of the log.
    fn scan(&self, ch: &mut Channel, events: &[ph_store::Event]) -> Result<()> {
        for event in events {
            ch.scanned_events = true;
            ch.progress.scanned = event.ordinal;
            self.queue_event(ch, event, false)?;
        }
        Ok(())
    }

    /// The store lost its last commits, so the positions of the queue in memory
    /// can belong to other operations now. Go back to the ones in the store. The
    /// running exchange can have moved a document further back, for example when
    /// its peer confirmed it again, so the lower position counts.
    async fn derive_again(&self, ch: &mut Channel) -> Result<()> {
        let record = self.reactor.store().get(STATE, &ch.storage_key()).await?;
        ensure!(
            record.revision == ch.revision,
            StoreError::Conflict(format!("the channel {} changed", ch.name))
        );
        let stored = record.value.context("Channel not found")?;
        let stored = self.read_channel(&ch.storage_key(), record.revision, stored)?;
        ch.pack();
        for (id, stored) in stored.catch_up {
            let from = ch.catch_up.entry(id).or_insert(stored);
            *from = stored.min(*from);
        }
        ch.progress.scanned = ch.progress.scanned.min(stored.progress.scanned);
        let told = ch.erasures.map_or(0, |now| now.told);
        ch.erasures = stored.erasures.map(|now| {
            let told = told.min(now.told);
            Erasing {
                told,
                seen: told,
                held: 0,
                ..now
            }
        });
        for (id, ordinal) in stored.marker_acks {
            ch.marker_acks.entry(id).or_insert(ordinal);
        }
        ch.memo = Default::default();
        Ok(())
    }

    /// Queue what the store has now. Returns the end of the log that this
    /// covers, or would cover if the queue had room.
    pub(crate) async fn derive_pending(&self, ch: &mut Channel) -> Result<u64> {
        self.derive(ch, &mut Fresh::default()).await
    }
    /// The same for a caller that sends the queue. It gets the new operations of
    /// a short queue, so that it does not read them again.
    async fn derive(&self, ch: &mut Channel, fresh: &mut Fresh) -> Result<u64> {
        loop {
            match self.derive_once(ch, fresh).await {
                Err(error) if self.is_new_damage(&error) => {}
                head => return head,
            }
        }
    }
    async fn derive_once(&self, ch: &mut Channel, fresh: &mut Fresh) -> Result<u64> {
        // Never use the permissions from this walk to emit edits that were
        // committed later. An arriving tail is picked up by the next page.
        let head = self.reactor.store().head().await?;
        let basis = self.basis(ch).await?;
        let looked = match &basis {
            Some(basis) => basis.looked(),
            None => self.reactor.structure().await?,
        };
        if ch.epoch.is_some_and(|epoch| epoch != looked.epoch) {
            self.derive_again(ch).await?;
        }
        ch.epoch = Some(looked.epoch);
        // This look finds the operations that the store left out.
        ch.unsent = 0;
        ch.hold_markers();
        let handled = basis.as_ref().map(|basis| basis.handled(ch));
        if let Some(basis) = basis.as_ref().filter(|basis| self.holds(ch, basis)) {
            // Nothing changed that decides which documents to exchange.
            if handled != ch.memo.markers {
                self.queue_markers(ch, looked).await?;
            }
            if let Some((known, _)) = &mut ch.memo.documents {
                known.clone_from(basis);
            }
        } else {
            let (visible, walk) = self.visibility(ch).await?;
            ch.outbox
                .retain(|p| p.marker || visible.get(&p.id).is_some_and(|s| s.contains(&p.scope)));
            // The erasure of a document that is gone can be later than the first
            // look. Only the earlier state tells that the peer had it.
            let gone = ch.visible.keys().filter(|id| !visible.contains_key(*id));
            let gone: Vec<_> = gone.cloned().collect();
            let looked = match gone.is_empty() && ch.owed.is_empty() {
                true => looked,
                false => self.reactor.structure().await?,
            };
            if ch.epoch == Some(looked.epoch) {
                self.queue_markers(ch, looked).await?;
            } else {
                // The next poll looks at the other log.
                ch.owed.extend(gone);
            }
            ch.catch_up.retain(|k, _| visible.contains_key(k));
            for (id, scopes) in &visible {
                if ch.progress.scanned > 0 && ch.visible.get(id) != Some(scopes) {
                    // A document that continues after a stop knows its place.
                    let from = ch.catch_up.entry(id.clone()).or_insert(0);
                    if ch.visible.contains_key(id) {
                        *from = 0;
                    }
                    // The document can be erased since the walk.
                    ch.outbox.retain(|p| p.marker || p.id != *id);
                }
            }
            ch.show(visible);
            ch.memo.documents = basis.map(|basis| (basis, Arc::new(walk)));
        }
        // Without room, some markers still wait for it.
        ch.memo.markers = handled.filter(|_| ch.outbox.len() < self.max_buffered);
        for id in ch.catch_up.keys().cloned().collect::<Vec<_>>() {
            // Nothing of it is sent now, and it starts again after that.
            if ch.visible.get(&id).is_some_and(BTreeSet::is_empty) {
                ch.catch_up.remove(&id);
                continue;
            }
            let mut after = ch.catch_up[&id];
            while ch.outbox.len() < self.max_buffered {
                let limit = (self.max_buffered - ch.outbox.len()).min(512);
                let limit = self.reactor.filling().step(limit) as u32;
                let events = self
                    .reactor
                    .store()
                    .document(&id, &ch.filter.branch, after, limit)
                    .await?;
                let done = events.len() < limit as usize
                    || events
                        .last()
                        .is_some_and(|e| e.ordinal >= ch.progress.scanned);
                for e in events {
                    if e.ordinal > ch.progress.scanned {
                        break;
                    }
                    after = e.ordinal;
                    self.queue_event(ch, &e, true)?;
                }
                if done {
                    ch.catch_up.remove(&id);
                    break;
                }
                ch.catch_up.insert(id.clone(), after);
            }
            if ch.outbox.len() >= self.max_buffered {
                return Ok(head);
            }
        }
        let visible = ch.visible.clone();
        let since = ch.progress.scanned;
        if since >= head {
            return Ok(head);
        }
        // The look came after the head, so it knows every event up to there.
        let has = |id: &str| visible.get(id).is_some_and(|scopes| !scopes.is_empty());
        let edited = self.reactor.edited(looked, since, has);
        let ids: Vec<&str> = match &edited {
            Some(ids) if ids.is_empty() => {
                ch.progress.scanned = head;
                return Ok(head);
            }
            Some(ids) => ids.iter().map(String::as_str).collect(),
            None => visible
                .keys()
                .map(String::as_str)
                .filter(|id| has(id))
                .collect(),
        };
        while ch.progress.scanned < head && ch.outbox.len() < self.max_buffered {
            let limit = (self.max_buffered - ch.outbox.len()).min(512);
            let few = self.reactor.filling().step(limit);
            let (store, branch) = (self.reactor.store(), ch.filter.branch.clone());
            let range = (ch.progress.scanned, head, limit as u32);
            let done = if few < limit && range.1 - range.0 > few as u64 {
                // Many short pages would each look at all of the rest again.
                let at = store
                    .positions(&ids, &branch, range.0, range.1, range.2)
                    .await?;
                for at in at.chunks(few) {
                    self.scan(ch, &store.events_at(at).await?)?;
                }
                at.len() < limit
            } else {
                let page = store
                    .collection(&ids, &branch, range.0, range.1, range.2)
                    .await?;
                let done = page.len() < limit;
                let first = ch.outbox.is_empty();
                self.scan(ch, &page)?;
                if first && done {
                    fresh.keep(page);
                }
                done
            };
            if done {
                ch.progress.scanned = head;
            }
        }
        Ok(head)
    }

    /// The next page for the peer, without what it has received and not yet
    /// confirmed. If an answer was lost, `received` is lower than what this side
    /// sent, and the peer gets it again.
    pub(crate) async fn outgoing(
        &self,
        ch: &mut Channel,
        received: u64,
    ) -> Result<(Vec<Envelope>, bool)> {
        let waits = |p: &Pointer| !p.taken && !(p.sent && p.ordinal <= received);
        let mut fresh = Fresh::default();
        let head = self.derive(ch, &mut fresh).await?;
        let mut result = Vec::<Row>::new();
        let mut retired = BTreeSet::new();
        let (mut bytes, mut filling) = (0, self.reactor.filling());
        let limit = match ch.role {
            Role::Serve => self.max_answer,
            Role::Request => {
                let accepted = ch.peer.as_ref().and_then(|peer| peer.max_request_bytes);
                accepted.map_or(PAGE_BYTES, page_within)
            }
        };
        // Counted now, because the page marks what it takes as sent.
        let waiting: Vec<_> = ch
            .outbox
            .iter()
            .filter(|p| waits(p))
            .map(|p| p.source)
            .collect();
        let mut pointers = ch.outbox.iter_mut().filter(|p| waits(p));
        // Fetch exact source positions in bounded groups. Backfill and
        // per-peer ordering mean the ordinals need not be contiguous.
        'page: while result.len() < self.page_size {
            let pending = pointers
                .by_ref()
                .take(filling.step(32.min(self.page_size - result.len())))
                .collect::<Vec<_>>();
            if pending.is_empty() {
                break;
            }
            let sources = pending
                .iter()
                .filter(|p| !p.marker && !fresh.0.contains_key(&p.source))
                .map(|p| p.source)
                .collect::<Vec<_>>();
            if !sources.is_empty() {
                // An operation can get damaged after its event was queued. Then
                // the next page leaves out its document.
                let events = match self.reactor.store().events_at(&sources).await {
                    Err(error) => {
                        let error = error.into();
                        if !self.is_new_damage(&error) {
                            return Err(error);
                        }
                        if result.is_empty() {
                            return Box::pin(self.outgoing(ch, received)).await;
                        }
                        break 'page;
                    }
                    events => events?,
                };
                fresh.0.extend(events.into_iter().map(|e| (e.ordinal, e)));
            }
            for pointer in pending {
                let row = if pointer.marker {
                    let record = self
                        .reactor
                        .marker(&pointer.id)
                        .await?
                        .context("purge marker missing")?;
                    Row {
                        context: ph_wire::Coordinates {
                            document_id: pointer.id.clone(),
                            document_type: record.document_type().into(),
                            branch: "main".into(),
                            scope: ph_wire::DOCUMENT.into(),
                            ordinal: pointer.ordinal,
                        },
                        operation: record.marker,
                    }
                } else {
                    let Some(event) = fresh.0.remove(&pointer.source) else {
                        // An irreversible purge may have removed this referenced row.
                        retired.insert(pointer.source);
                        continue;
                    };
                    ensure!(
                        event.stream.document_id == pointer.id
                            && event.stream.scope == pointer.scope
                            && event.stream.branch == ch.filter.branch,
                        "corrupt sync outbox pointer"
                    );
                    let mut row = event_row(&event)?;
                    row.context.ordinal = pointer.ordinal;
                    row
                };
                let size = ph_wire::Weight::measure(&row)?.bytes();
                let full = !result.is_empty() && bytes + size > limit;
                if full || !filling.takes(&row)? {
                    break 'page;
                }
                bytes += size;
                pointer.sent = true;
                ch.progress.emitted = ch.progress.emitted.max(pointer.ordinal);
                result.push(row);
            }
        }
        ch.outbox.retain(|p| !retired.contains(&p.source));
        let waiting = waiting.iter().filter(|at| !retired.contains(at)).count();
        // Not the end of the log now. Somebody can edit another drive of a busy
        // server at any time, and then no client would ever be up to date.
        let has_more =
            waiting > result.len() || !ch.catch_up.is_empty() || ch.progress.scanned < head;
        // A transport envelope contains one document, branch and scope.
        // Consecutive chunks of that document can depend on the earlier key.
        let mut envelopes = Vec::<Envelope>::new();
        let mut latest = BTreeMap::<DocumentKey, String>::new();
        for row in result {
            let key = row.context.key();
            if let Some(last) = envelopes.last_mut()
                && last
                    .rows()
                    .first()
                    .is_some_and(|r| r.context.key() == key && r.context.scope == row.context.scope)
            {
                last.operations
                    .as_mut()
                    .context("expected operations")?
                    .push(row);
                continue;
            }
            let name = format!("e{}", row.context.ordinal);
            let deps = latest.insert(key, name.clone()).into_iter().collect();
            envelopes.push(Envelope::operations(
                ch.transport_id(),
                name,
                deps,
                vec![row],
            ));
        }
        Ok((envelopes, has_more))
    }
}
