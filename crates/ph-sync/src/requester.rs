use crate::filling::Filling;
use crate::quarantine::{Cause, MARKER_REFUSED, UNSUPPORTED, received};
use crate::{
    Channel, DeadLetter, Envelope, Filter, Manifest, Page, Poll, Role, SyncManager, Touch, Touched,
};
use anyhow::{Context, Result, ensure};
use ph_rt::async_trait;
use ph_rt::duty::{Budget, CancellationToken};
use ph_rt::time::{Instant, SystemTime, UNIX_EPOCH};
use ph_store::{Commit, StoreError};
use ph_wire::{Fault, Weight, protocols};
use serde::{Deserialize, Serialize};
use std::{sync::PoisonError, time::Duration};

#[async_trait]
pub trait Transport: Send + Sync {
    /// Stable endpoint identity. Prevents accidental reuse of acknowledgements
    /// after an application redirects a saved channel to another server.
    fn source(&self) -> Option<String> {
        None
    }
    async fn touch(&self, input: Touch) -> Result<Touched>;
    async fn poll(&self, input: Poll) -> Result<Page>;
    async fn push(
        &self,
        envelopes: &[Envelope],
        peer_manifest_revision: Option<String>,
    ) -> Result<bool>;
}
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Remote {
    pub id: String,
    pub name: String,
    pub collection_id: String,
    pub filter: Filter,
    /// Do not send operations from before this time, in milliseconds since
    /// 1970. As in TypeScript, the peer still sends all of its operations.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub since: Option<i64>,
}
impl Remote {
    pub fn drive(id: &str, drive: &str) -> Self {
        Self::branch(id, drive, "main")
    }
    pub fn branch(id: &str, drive: &str, branch: &str) -> Self {
        Self {
            id: id.into(),
            name: id.into(),
            collection_id: ph_drive::collection(drive, branch),
            filter: Filter::all(branch),
            since: None,
        }
    }
    pub fn only(mut self, ids: Vec<String>) -> Self {
        self.filter.document_id = ids;
        self
    }
    pub fn scopes(mut self, scopes: Vec<String>) -> Self {
        self.filter.scope = scopes;
        self
    }
    pub fn since(mut self, millis: i64) -> Self {
        self.since = Some(millis);
        self
    }
    /// What a channel sends first. A peer refuses it to an account without
    /// access.
    pub fn touch(&self, manager: &SyncManager) -> Touch {
        Touch {
            id: self.id.clone(),
            name: self.name.clone(),
            collection_id: self.collection_id.clone(),
            filter: self.filter.clone(),
            // Only the operations that the peer sends depend on this value. A
            // document without its first operations cannot be read.
            since_timestamp_utc_ms: "0".into(),
            manifest: Some(manager.manifest().clone()),
        }
    }
}

#[derive(Debug, Default, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Exchange {
    pub polls: usize,
    pub renegotiations: usize,
    pub received: usize,
    pub applied: usize,
    pub rejected: usize,
    pub duplicates: usize,
    pub pushed: usize,
    pub processed: u64,
    pub acknowledged: u64,
    pub pending: usize,
    pub held: usize,
    pub dead_letters: usize,
    /// What is wrong with the whole channel, although the exchange succeeded.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub notice: Option<String>,
    /// The budget ended first, so another exchange has to follow now.
    #[serde(skip)]
    pub paused: bool,
    /// The time since the last exchange that moved an operation. It counts over
    /// restarts.
    #[serde(skip)]
    pub quiet: Duration,
}
impl Exchange {
    /// Note in the channel whether something moved. Save it after this.
    fn note_change(&mut self, ch: &mut Channel) -> Result<()> {
        let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis() as i64;
        if self.received + self.pushed > 0 {
            ch.changed_at = Some(now);
        }
        // Somebody can set the clock back.
        let changed = ch.changed_at.map_or(now, |at| at.min(now));
        ch.changed_at = Some(changed);
        self.quiet = Duration::from_millis((now - changed) as u64);
        Ok(())
    }
    fn describe(&mut self, ch: &Channel) {
        self.pending = ch.unsettled();
        self.held = ch.held();
        self.dead_letters = ch.dead_letters.len();
        self.notice = ch.notice().map(Into::into);
        self.processed = ch.progress.processed;
        self.acknowledged = ch.progress.acknowledged;
    }
}

/// What both peers announced in the last exchange, if it succeeded. The next one
/// goes on without another touch, as in TypeScript.
#[derive(Clone)]
pub(crate) struct Session {
    announced: Option<String>,
    /// The revision that the peer holds of this side. It stays behind when the
    /// clock here was ahead at an earlier start.
    held: Option<String>,
    /// The last pushed position without a confirmation, if the limit ended the
    /// exchange before that.
    awaiting: u64,
    /// How long nothing had moved then.
    still: Duration,
    /// The last position that the peer confirmed.
    confirmed: u64,
    /// The peer can still add operations to the channel.
    filling: Option<Filling>,
}

/// What the store has of a channel. Another save moves its revision.
struct Stored {
    revision: u64,
    state: Channel,
}
impl Stored {
    fn of(ch: &mut Channel) -> Self {
        let (revision, state) = (ch.revision, ch.lasting());
        Self { revision, state }
    }
}

/// For a server that cannot say whether it has more.
const NOTHING: &str = "the server sent nothing. Either it does not have this drive, or it needs more time. Synchronize again";
const TOO_LARGE: &str = "GraphQL HTTP 413";

/// The peer will refuse these operations each time. Other errors, such as an
/// expired login or a busy server, are not about them.
fn is_refusal(error: &anyhow::Error) -> bool {
    let message = format!("{error:#}");
    if message.contains("UNAUTHENTICATED") || message.contains("authentication required") {
        return false;
    }
    if message.starts_with("GraphQL HTTP ") {
        return message.starts_with(TOO_LARGE);
    }
    [
        "Forbidden",
        "FORBIDDEN",
        "BAD_USER_INPUT",
        "DocumentPurgedError",
        "outside channel filter",
        "PushRefusedError",
    ]
    .iter()
    .any(|reason| message.contains(reason))
}

/// TypeScript finds the error by the same text.
fn is_unknown_channel(error: &anyhow::Error) -> bool {
    format!("{error:#}").contains("Channel not found")
}

/// How long a peer can take to apply what it received, before the channel looks
/// for a document that the peer holds back.
const PATIENCE: Duration = Duration::from_secs(8);
/// A larger page is stored before this side asks for the next one, because the
/// memory has both.
const AHEAD_BYTES: usize = 1 << 20;
/// The most refusals of one poll, as `MAX_POLLED_REFUSALS` in TypeScript. A
/// TypeScript server drops the ones after it.
const MAX_POLLED_REFUSALS: usize = 100;
/// How many times an exchange looks for news after both sides had everything.
/// Without a limit it would not end while somebody edits all the time.
const ROUNDS: usize = 10;
/// Without own edits, the next look for them between two pages comes after so
/// many times what the last one took, within these limits. Each look can go
/// through all documents of a drive that is just arriving.
const LOOK: (u32, Duration, Duration) = (20, Duration::from_secs(1), Duration::from_secs(60));
/// After an error of the peer, which still sends its own operations.
const AGAIN: Duration = Duration::from_secs(3);

async fn delay(ms: u32) {
    ph_rt::time::sleep(Duration::from_millis(ms.into())).await;
}

/// Gives up a request when the host stops. The work with the store always ends.
struct Stoppable<'a> {
    transport: &'a dyn Transport,
    stop: &'a CancellationToken,
}
impl Stoppable<'_> {
    async fn wait<T>(&self, answer: impl Future<Output = Result<T>>) -> Result<T> {
        let answer = self.stop.run_until_cancelled(answer).await;
        answer.context("the exchange was stopped")?
    }
}
#[async_trait]
impl Transport for Stoppable<'_> {
    fn source(&self) -> Option<String> {
        self.transport.source()
    }
    async fn touch(&self, input: Touch) -> Result<Touched> {
        self.wait(self.transport.touch(input)).await
    }
    async fn poll(&self, input: Poll) -> Result<Page> {
        self.wait(self.transport.poll(input)).await
    }
    async fn push(
        &self,
        envelopes: &[Envelope],
        peer_manifest_revision: Option<String>,
    ) -> Result<bool> {
        let push = self.transport.push(envelopes, peer_manifest_revision);
        self.wait(push).await
    }
}

async fn push(
    transport: &dyn Transport,
    envelopes: &[Envelope],
    revision: &Option<String>,
) -> Result<()> {
    let taken = transport.push(envelopes, revision.clone()).await;
    let taken = taken.map_err(|error| match format!("{error:#}") {
        text if text.starts_with(TOO_LARGE) => anyhow::anyhow!(
            "{TOO_LARGE}: this is more than the server, or a proxy in front of it, accepts in one request. If the server has another address without this limit, connect to that one"
        ),
        _ => error,
    });
    ensure!(taken?, "PushRefusedError");
    Ok(())
}

impl SyncManager {
    pub async fn register(&self, remote: &Remote, source: Option<String>) -> Result<Channel> {
        let _guard = self.lock(&Role::Request.key(&remote.id)).await;
        let mut tries = 0;
        loop {
            // Servers with one store have the same peers and start together.
            match self.register_unlocked(remote, source.clone()).await {
                Err(error) if self.raced(&error, &mut tries).await => {}
                registered => return registered,
            }
        }
    }
    async fn register_unlocked(&self, remote: &Remote, source: Option<String>) -> Result<Channel> {
        let input = remote.touch(self);
        let mut requested = Channel::new(Role::Request, &input, self.reactor.subject())?;
        let (rev, stored) = self.maybe(Role::Request, &remote.id).await?;
        if let Some(mut ch) = stored {
            ensure!(
                ch.collection_id == remote.collection_id
                    && ch.filter == requested.filter
                    && ch.source == source,
                "ChannelBindingMismatchError"
            );
            if ch.since != remote.since {
                ch.since = remote.since;
                self.save(&mut ch, Commit::default()).await?;
            }
            return Ok(ch);
        }
        self.clear_rest(&requested.storage_key(), rev).await?;
        requested.source = source;
        requested.since = remote.since;
        requested.revision = rev;
        self.save(&mut requested, Commit::default()).await?;
        Ok(requested)
    }

    /// Announce this side to the peer, which refuses it here when it has no
    /// access. Nothing is exchanged yet.
    pub async fn greet(&self, remote: &Remote, transport: &dyn Transport) -> Result<()> {
        let _guard = self.lock(&Role::Request.key(&remote.id)).await;
        let mut ch = self.register_unlocked(remote, transport.source()).await?;
        self.handshake(&mut ch, remote, transport, false).await?;
        Ok(())
    }

    async fn handshake(
        &self,
        ch: &mut Channel,
        remote: &Remote,
        transport: &dyn Transport,
        restored: bool,
    ) -> Result<Option<String>> {
        let key = |m: &Option<Manifest>| m.as_ref().and_then(|m| m.app_key.clone());
        let known = key(&ch.peer);
        let mut touch = remote.touch(self);
        touch.id = ch.transport_id().to_owned();
        if let Some(manifest) = &mut touch.manifest {
            manifest.positions = Some(ch.positions());
            manifest.reads_ahead = true;
        }
        let mut reply = transport.touch(touch.clone()).await?;
        ensure!(reply.success, "TouchChannelError");
        // A backup can predate a push that this same peer has committed.
        // Its ack is invalid for the restored queue. Never skip any of the
        // local queue, even when all of its positions fall under that ack.
        // A backup can also predate operations that came from the peer, which
        // does not send again what the lost store confirmed. Only the restore
        // itself can tell that.
        let announced = key(&reply.manifest);
        let replaced = known.is_some() && known != announced;
        // A copy of a channel that never had an answer is no exception, because
        // the peer can have answered the lost store.
        let ahead = reply.ack_ordinal > ch.progress.emitted
            && known.is_some()
            && ch.last_exchange_at.is_some()
            && !replaced;
        if restored && (ch.restored || ahead) && !ch.is_local_port() {
            // Not every server has a key.
            ensure!(
                !replaced,
                "ChannelRestoreRefusedError: the server has another key than at the time of the backup. Check its address, or connect to it with another channel name"
            );
            ensure!(ch.staged == 0, "UnprocessedInbox");
            touch.id = uuid::Uuid::new_v4().to_string();
            touch.manifest = Some(Manifest {
                reads_ahead: true,
                ..self.manifest().clone()
            });
            let fresh = transport.touch(touch.clone()).await?;
            ensure!(
                fresh.success && fresh.ack_ordinal == 0 && key(&fresh.manifest) == announced,
                "ChannelRestoreRefusedError"
            );
            // Install the new binding and a full rescan in a single guarded
            // commit. All pointers can be rederived from the journal and
            // durable markers. Keep prior holds, refusals and diagnostics.
            ch.replacement_id = Some(touch.id);
            ch.last_exchange_at = None;
            ch.progress = crate::Progress {
                signature_refusals: ch.progress.signature_refusals,
                unlisted_refusals: ch.progress.unlisted_refusals,
                ..Default::default()
            };
            ch.take_back_markers();
            ch.outbox.clear();
            ch.unsent = 0;
            ch.catch_up.clear();
            ch.unconfirmed = Default::default();
            reply = fresh;
        }
        ch.restored &= !restored;
        let revision = reply.manifest.as_ref().map(|m| m.revision.clone());
        let says = |m: &mut Manifest| std::mem::take(&mut m.older_copy);
        ch.hear_older_copy(reply.manifest.as_mut().is_some_and(says));
        ch.negotiate(reply.manifest)?;
        // A new start can confirm later rows, but it lost the ones before them.
        ch.meet(revision.as_ref());
        // Only the next poll tells which erasures the server refused, and it
        // has this position too.
        let markers = ch.outbox.iter().filter(|p| p.marker);
        let first = markers.map(|p| p.ordinal - 1).min();
        ch.confirm(reply.ack_ordinal.min(first.unwrap_or(u64::MAX)))?;
        self.save(ch, Commit::default()).await?;
        Ok(revision)
    }

    /// Find out which documents of a refused page the peer refuses. Send them
    /// in the order of their positions, so that an acknowledgement never covers
    /// one that was not sent. Returns the last position that the peer has.
    async fn push_documents(
        &self,
        ch: &mut Channel,
        transport: &dyn Transport,
        envelopes: &[Envelope],
        revision: &Option<String>,
        result: &mut Exchange,
    ) -> Result<u64> {
        let mut highest = 0;
        for envelope in envelopes {
            let rows = envelope.rows();
            let Some(last) = rows.last() else { continue };
            if ch.is_rejected(&last.context.document_id) {
                continue;
            }
            let position = last.context.ordinal;
            match push(transport, std::slice::from_ref(envelope), revision).await {
                Ok(()) => {
                    self.push_ended(&ch.id, true);
                    result.pushed += rows.len();
                    highest = position;
                }
                Err(error) if is_refusal(&error) => self.reject(ch, rows, &error).await?,
                Err(error) => {
                    self.push_ended(&ch.id, false);
                    return Err(error);
                }
            }
        }
        Ok(highest)
    }

    /// Run a bounded bidirectional exchange. If others edit all the time, it
    /// ends with what the peer had after some rounds, and the next exchange
    /// takes the rest. A successful push is not an
    /// acknowledgement. Reconnects retransmit the same signed payloads after
    /// reconciling the remote's durable ack from touchChannel. It fails after
    /// this time without progress.
    pub async fn sync(
        &self,
        remote: &Remote,
        transport: &dyn Transport,
        timeout: Duration,
    ) -> Result<Exchange> {
        let budget = Budget::unlimited();
        self.sync_within(remote, transport, timeout, &budget).await
    }

    /// As [`SyncManager::sync`], with a limit for the pages and the operations
    /// in them. [`Exchange::paused`] tells that the limit ended it. When the
    /// host stops, a request in flight is given up, but no work with the store.
    pub async fn sync_within(
        &self,
        remote: &Remote,
        transport: &dyn Transport,
        timeout: Duration,
        budget: &Budget,
    ) -> Result<Exchange> {
        self.observed(remote, transport, timeout, false, budget)
            .await
    }

    async fn observed(
        &self,
        remote: &Remote,
        transport: &dyn Transport,
        timeout: Duration,
        restored: bool,
        budget: &Budget,
    ) -> Result<Exchange> {
        let observed = self.observe(&remote.id);
        let transport = Stoppable {
            transport,
            stop: budget.stop(),
        };
        let result = self
            .exchange(remote, &transport, timeout, restored, budget)
            .await;
        // The end of this host is not a failure of the peer.
        if result.is_ok() || !budget.stop().is_cancelled() {
            observed.end(&result);
        }
        result
    }

    /// Whether something waits for the peer, for example an edit after the last
    /// exchange. This asks only the store.
    pub async fn has_news(&self, remote: &Remote) -> Result<bool> {
        let _guard = self.lock(&Role::Request.key(&remote.id)).await;
        let (_, Some(mut ch)) = self.maybe(Role::Request, &remote.id).await? else {
            return Ok(true);
        };
        self.derive_pending(&mut ch).await?;
        Ok(!ch.catch_up.is_empty() || ch.outbox.iter().any(|p| !p.taken))
    }

    /// As [`SyncManager::sync_within`], for the first exchange after opening a
    /// saved profile or restoring a backup.
    /// A previously negotiated peer may have progressed beyond that image.
    /// In that case restart on a new empty transport channel, keeping the
    /// configured remote, endpoint, filter, and signed operations intact.
    /// All subsequent polls enforce the ordinary strict ack bounds.
    pub async fn sync_after_restore(
        &self,
        remote: &Remote,
        transport: &dyn Transport,
        timeout: Duration,
        budget: &Budget,
    ) -> Result<Exchange> {
        self.observed(remote, transport, timeout, true, budget)
            .await
    }

    pub(crate) fn end_session(&self, id: &str) -> Option<Session> {
        let sessions = self.sessions.lock();
        let mut sessions = sessions.unwrap_or_else(PoisonError::into_inner);
        sessions.remove(id)
    }
    fn keep_session(&self, id: &str, session: Session) {
        let sessions = self.sessions.lock();
        let mut sessions = sessions.unwrap_or_else(PoisonError::into_inner);
        sessions.insert(id.to_owned(), session);
    }
    /// The next question to the peer, which has sent everything up to
    /// `received`. It confirms only what the store knows as processed.
    fn question(&self, ch: &Channel, received: u64) -> Poll {
        let refusals = ch.refusals.iter().take(MAX_POLLED_REFUSALS);
        Poll {
            channel_id: ch.transport_id().to_owned(),
            outbox_ack: ch.confirmable(),
            outbox_latest: received,
            manifest_revision: Some(self.manifest().revision.clone()),
            refusals: Some(refusals.cloned().collect()),
        }
    }
    /// Save the end of the last page after an error. Without this, the peer does
    /// not hear of it while the error comes each time. If the next page is
    /// already in the channel, the store can have it or not, so nothing is saved.
    /// The next exchange then applies the last page again.
    async fn save_end(&self, ch: &mut Channel) -> Result<()> {
        if ch.ending.page.is_some() && ch.inbox.is_none() && ch.parts == 0 {
            self.save(ch, Commit::default()).await?;
        }
        Ok(())
    }
    /// Save the channel if anything changed.
    async fn keep(&self, ch: &mut Channel, stored: &mut Stored) -> Result<()> {
        let is_known = stored.revision == ch.revision && ch.ending.page.is_none();
        let known = is_known.then_some(&stored.state);
        self.save_request(ch, known).await?;
        *stored = Stored::of(ch);
        Ok(())
    }

    async fn exchange(
        &self,
        remote: &Remote,
        transport: &dyn Transport,
        timeout: Duration,
        restored: bool,
        budget: &Budget,
    ) -> Result<Exchange> {
        let _guard = self.lock(&Role::Request.key(&remote.id)).await;
        let mut ch = self.register_unlocked(remote, transport.source()).await?;
        let mut stored = Stored::of(&mut ch);
        self.settle(&mut ch, false).await?;
        // An app without a server has no other time for this.
        self.retry_due(&mut ch).await?;
        // An error below leaves no session, so the next exchange begins with a
        // touch.
        let mut session = self.end_session(&remote.id).filter(|_| !restored);
        // Usually the revision of the held manifest. A server with a slow clock
        // announces an older one, which the channel ignores.
        let mut announced = match &session {
            Some(session) => session.announced.clone(),
            None => {
                let announced = self.handshake(&mut ch, remote, transport, restored).await?;
                stored = Stored::of(&mut ch);
                announced
            }
        };
        ch.offer_due()?;
        ch.drop_stale_refusals();
        let mut held = session.as_ref().and_then(|session| session.held.clone());
        let mut result = Exchange::default();
        let mut awaiting = session.as_ref().map_or(0, |session| session.awaiting);
        let mut confirmed = session.as_ref().map_or(0, |session| session.confirmed);
        let (mut idle, mut rounds, mut sent) = (0, 0, 0);
        let mut filling = match &session {
            Some(session) => session.filling.clone(),
            None => ch.filling()?,
        };
        // A part ends only after an answer that this side could use. A new
        // agreement alone is no progress, and the next part would repeat it.
        let mut heard = false;
        // The last time that the peer took or confirmed something.
        let mut progress = Instant::now();
        let patience = PATIENCE.min(timeout / 3);
        // The last time that anything moved in one of the directions.
        let still = session.as_ref().map_or(Duration::ZERO, |s| s.still);
        let mut moved = progress.checked_sub(still).unwrap_or(progress);
        // When own edits can go between two pages again.
        let mut look = Instant::now();
        // Whether the peer has more pages.
        let mut between = false;
        // Whether own edits left, so that a part with a small limit has some
        // progress too.
        let mut pushed = false;
        // The next page, if it came while this side stored the last one.
        let mut ahead = None;
        // Whether the peer sent something again that this side has. An earlier
        // version behind the same address does, and then nothing comes ahead.
        let mut repeats = false;
        loop {
            ensure!(moved.elapsed() < timeout, "SyncTimeoutError");
            // The wait for a confirmation has its own limit, and it finds the
            // document that the peer never confirms. It begins after the last
            // page.
            let waits = !between && awaiting > ch.progress.acknowledged;
            // A page in hand comes again in the next part.
            if heard && !waits && budget.spent() {
                break;
            }
            // A question ahead has no refusals, and none that came since. It
            // also did not confirm the last page.
            let early = ahead.is_some();
            let told = match early {
                true => 0,
                false => ch.refusals.len().min(MAX_POLLED_REFUSALS),
            };
            let answer = match ahead.take() {
                Some(answer) => answer,
                None => {
                    let question = self.question(&ch, ch.progress.seen);
                    transport.poll(question).await
                }
            };
            let page = match answer {
                // The server removed the channel while nobody used it.
                Err(error) if session.take().is_some() && is_unknown_channel(&error) => {
                    announced = self.handshake(&mut ch, remote, transport, false).await?;
                    filling = ch.filling()?;
                    held = None;
                    awaiting = 0;
                    continue;
                }
                Err(error) => {
                    self.save_end(&mut ch).await?;
                    return Err(error);
                }
                Ok(page) => page,
            };
            // The work for this page is no time that the peer needed.
            let mut waited = progress.elapsed();
            session = None;
            if page.ack_ordinal < std::mem::replace(&mut confirmed, page.ack_ordinal) {
                // The next touch tells whether this is an older copy.
                announced = self.handshake(&mut ch, remote, transport, false).await?;
                filling = ch.filling()?;
                held = None;
                awaiting = 0;
                continue;
            }
            result.polls += 1;
            budget.item();
            let current = page.peer_manifest_revision.as_deref() == Some(&self.manifest().revision);
            if page.manifest_revision != announced
                || !current && (held.is_none() || page.peer_manifest_revision != held)
            {
                held = page.peer_manifest_revision;
                result.renegotiations += 1;
                ensure!(
                    result.renegotiations <= 4,
                    "peer manifest did not stabilize"
                );
                announced = self.handshake(&mut ch, remote, transport, false).await?;
                filling = ch.filling()?;
                awaiting = 0;
                continue;
            }
            heard = true;
            // A server reads nothing of a poll that it answers with a new manifest.
            ch.refusals.drain(..told);
            ch.last_exchange_at = Some(ph_wire::parse_millis(&ph_wire::timestamp())?);
            let before = ch.progress.acknowledged;
            ch.confirm(page.ack_ordinal)?;
            let mut reported = vec![];
            let letters = received(page.dead_letters)?;
            let unknown = |ch: &Channel, l: &DeadLetter| {
                l.error_type == MARKER_REFUSED && !ch.marker_refusals.contains(&l.document_id)
            };
            // The letter can be older than the last answer of the server. It
            // decides again when it gets the marker again.
            let markers = letters.iter().filter(|l| unknown(&ch, l));
            let markers = markers.filter(|l| !ch.will_send_marker(&l.document_id));
            let markers = markers.map(|l| l.document_id.clone()).collect();
            self.note_refusals(&mut ch, markers).await?;
            for letter in letters {
                // This side never sent the marker.
                if unknown(&ch, &letter) {
                    continue;
                }
                if letter.error_type == UNSUPPORTED {
                    // As in TypeScript, this is no failure: the document waits
                    // until the server announces that it can run it.
                    ch.drop_failed(&letter);
                    let id = letter.document_id;
                    if ch.visible.contains_key(&id) || ch.holds.contains_key(&id) {
                        ch.refused.insert(id);
                    }
                    continue;
                }
                let known = ch
                    .dead_letters
                    .iter_mut()
                    .find(|d| d.document_id == letter.document_id && d.job_id == letter.job_id);
                let has_room = match known {
                    Some(known) => {
                        known.clone_from(&letter);
                        true
                    }
                    None => ch.add_letter(letter.clone()),
                };
                // The channel knows the refusal itself without the letter.
                if has_room || letter.error_type != MARKER_REFUSED {
                    reported.push(letter);
                }
            }
            ch.note_reports(&reported);
            ch.reject_reported(&reported)?;
            awaiting = ch.awaited(awaiting);
            if before != ch.progress.acknowledged {
                progress = Instant::now();
                moved = progress;
            }
            let count: usize = page.envelopes.iter().map(|e| e.rows().len()).sum();
            budget.rows(count);
            let mut fills = false;
            if let Some(filling) = &mut filling {
                filling.hear(count);
                // People do not make more than a page of edits between two polls.
                fills = count == 0 || between || filling.is_older(&page.envelopes);
            }
            if count > 0 {
                let known = ch.progress.processed;
                let rows = page.envelopes.iter().flat_map(|e| e.rows());
                let places = rows.map(|row| row.context.ordinal);
                repeats |= places.clone().any(|place| place <= ch.progress.seen);
                let high = places.max().unwrap_or(0);
                // Own edits that are due go before the next page.
                let is_quiet = awaiting > ch.progress.acknowledged || Instant::now() < look;
                let follows = page.has_more
                    && is_quiet
                    && ch.reads_ahead()
                    && !repeats
                    && ch.refusals.is_empty()
                    && !budget.spent()
                    && Weight::measure(&page.envelopes)?.bytes() <= AHEAD_BYTES;
                let question = self.question(&ch, high.max(ch.progress.seen));
                ch.ending.follows = follows;
                let accepted = self.accept_page(&mut ch, page.envelopes.into());
                let accepted = if follows {
                    // Both go on to their end. The peer can have the same store.
                    let (accepted, answer) = tokio::join!(accepted, transport.poll(question));
                    ahead = Some(answer);
                    accepted
                } else {
                    accepted.await
                };
                let receipt = match accepted {
                    Ok(receipt) => receipt,
                    Err(error) => {
                        self.save_end(&mut ch).await?;
                        return Err(error);
                    }
                };
                ch.ending.follows = false;
                if ch.ending.page.is_none() {
                    stored = Stored::of(&mut ch);
                }
                // A peer can send the same page again and again.
                if ch.progress.processed > known || receipt.applied > 0 {
                    moved = Instant::now();
                }
                result.received += count;
                result.applied += receipt.applied;
                result.rejected += receipt.rejected;
                result.duplicates += receipt.duplicates;
                if let Some(filling) = &mut filling {
                    filling.stored();
                }
            }
            // A side that is far behind sends its own edits between the pages. As
            // always, it sends the next ones when the peer has the last ones.
            if std::mem::replace(&mut between, page.has_more) && !between {
                // Before this, the peer had more to do than to confirm.
                waited = Duration::ZERO;
                progress = Instant::now();
            }
            if between && (awaiting > ch.progress.acknowledged || Instant::now() < look) {
                // The commit of the next page has the end of this one.
                if ahead.is_none() {
                    self.keep(&mut ch, &mut stored).await?;
                }
                if count == 0 {
                    delay(15).await;
                }
                continue;
            }
            if awaiting > ch.progress.acknowledged && (ch.is_pinned() || waited >= patience) {
                ch.leave(awaiting, None);
                let held = if ch.is_pinned() { None } else { ch.pin() };
                if let Some(letter) = held {
                    self.reject_letter(&mut ch, letter, Cause::Unconfirmed, false)
                        .await?;
                }
                self.keep(&mut ch, &mut stored).await?;
                awaiting = 0;
                continue;
            }
            if awaiting > ch.progress.acknowledged {
                self.keep(&mut ch, &mut stored).await?;
                if before == ch.progress.acknowledged && count == 0 {
                    idle += 1;
                    delay((10 << idle.min(4)).min(160)).await;
                }
                continue;
            }
            idle = 0;
            if pushed && budget.spent() {
                break;
            }
            let began = Instant::now();
            // Somebody can edit here all the time too.
            let (envelopes, more) = match !between && rounds.max(sent) >= ROUNDS {
                true => (vec![], false),
                false => self.outgoing(&mut ch, 0).await?,
            };
            self.keep(&mut ch, &mut stored).await?;
            if envelopes.is_empty() {
                look = Instant::now() + (began.elapsed() * LOOK.0).clamp(LOOK.1, LOOK.2);
            }
            let ends = usize::from(!between && !more);
            // Own edits must not go on for ever, and they do not end the wait for
            // the operations of the peer.
            match fills {
                true if envelopes.is_empty() => {}
                true => sent += ends,
                false => rounds += ends,
            }
            if !envelopes.is_empty() {
                let supported = ch.peer.as_ref().is_some_and(|m| {
                    envelopes.iter().flat_map(|e| e.rows()).all(|r| {
                        if r.operation.action.kind == ph_reactor::PURGE_ACTION {
                            m.supports("document-purge", 1)
                        } else {
                            m.held(&protocols()).is_none()
                        }
                    })
                });
                if !supported {
                    ensure!(between, Fault::PEER_PROTOCOL_UNSUPPORTED);
                    look = Instant::now() + AGAIN;
                    continue;
                }
                let rows = |list: &[Envelope]| list.iter().map(|e| e.rows().len()).sum::<usize>();
                let sending = rows(&envelopes);
                pushed = true;
                let highest = envelopes
                    .iter()
                    .flat_map(|e| e.rows())
                    .map(|r| r.context.ordinal)
                    .max()
                    .unwrap_or(0);
                match push(transport, &envelopes, &announced).await {
                    Ok(()) => {
                        self.push_ended(&ch.id, true);
                        result.pushed += sending;
                        awaiting = highest;
                        progress = Instant::now();
                        moved = progress;
                        continue;
                    }
                    Err(error) if is_refusal(&error) => {
                        awaiting = if let [only] = envelopes.as_slice() {
                            self.reject(&mut ch, only.rows(), &error).await?;
                            moved = Instant::now();
                            0
                        } else {
                            let refused =
                                |ch: &Channel| ch.rejected.len() + ch.marker_refusals.len();
                            let before = (result.pushed, refused(&ch));
                            let highest = self
                                .push_documents(
                                    &mut ch,
                                    transport,
                                    &envelopes,
                                    &announced,
                                    &mut result,
                                )
                                .await;
                            if highest.is_ok() || before != (result.pushed, refused(&ch)) {
                                moved = Instant::now();
                            }
                            // After an error of the own store, the channel here
                            // can be ahead of the stored one.
                            let own = |error: &anyhow::Error| error.is::<StoreError>();
                            if between && highest.as_ref().is_err_and(|error| !own(error)) {
                                look = Instant::now() + AGAIN;
                                continue;
                            }
                            highest?
                        };
                        progress = Instant::now();
                        continue;
                    }
                    Err(error)
                        if format!("{error:#}").contains("PEER_PROTOCOL_UNSUPPORTED")
                            && result.renegotiations < 4 =>
                    {
                        result.renegotiations += 1;
                        announced = self.handshake(&mut ch, remote, transport, false).await?;
                        filling = ch.filling()?;
                        awaiting = 0;
                        heard = false;
                        continue;
                    }
                    Err(error) => {
                        self.push_ended(&ch.id, false);
                        if between {
                            look = Instant::now() + AGAIN;
                            continue;
                        }
                        return Err(error);
                    }
                }
            }
            if between {
                if count == 0 {
                    delay(15).await;
                }
                continue;
            }
            if more || (count > 0 || early) && rounds < ROUNDS {
                continue;
            }
            // Without own operations, this side has no copy of the drive either.
            let new = ch.progress.seen == 0 && ch.progress.emitted == 0;
            let wait = filling.as_ref().and_then(|f| f.wait(new, timeout));
            if let Some(wait) = wait.filter(|_| rounds < ROUNDS) {
                ph_rt::time::sleep(wait).await;
                continue;
            }
            ch.settle_offers();
            result.note_change(&mut ch)?;
            self.keep(&mut ch, &mut stored).await?;
            result.describe(&ch);
            if new && filling.is_some() && result.notice.is_none() {
                result.notice = Some(NOTHING.into());
            }
            let session = Session {
                announced,
                held,
                awaiting: 0,
                still: Duration::ZERO,
                confirmed,
                filling: None,
            };
            self.keep_session(&remote.id, session);
            return Ok(result);
        }
        result.note_change(&mut ch)?;
        self.keep(&mut ch, &mut stored).await?;
        result.paused = true;
        result.describe(&ch);
        let session = Session {
            announced,
            held,
            awaiting,
            still: moved.elapsed(),
            confirmed,
            filling,
        };
        self.keep_session(&remote.id, session);
        Ok(result)
    }
}
