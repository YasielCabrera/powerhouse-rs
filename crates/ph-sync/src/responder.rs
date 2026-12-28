use crate::{
    Channel, Envelope, Page, Poll, Role, SyncManager, Touch, Touched, Transport, moves::door,
    quarantine::temporary,
};
use anyhow::{Result, ensure};
use ph_reactor::Subject;
use ph_rt::async_trait;
use ph_store::Commit;
use ph_wire::Fault;
use serde_json::json;
use std::{borrow::Cow, sync::Arc};

#[derive(Clone)]
pub struct LocalPeer {
    pub manager: SyncManager,
    pub subject: Subject,
}
#[async_trait]
impl Transport for LocalPeer {
    async fn touch(&self, input: Touch) -> Result<Touched> {
        self.manager.touch(&self.subject, input).await
    }
    async fn push(&self, envelopes: &[Envelope], _: Option<String>) -> Result<bool> {
        self.manager
            .push_from(&self.subject, envelopes.into())
            .await
    }
    async fn poll(&self, input: Poll) -> Result<Page> {
        self.manager.poll(&self.subject, input).await
    }
}
/// The most refusals of one poll. An earlier version sends so many.
const TAKEN_REFUSALS: usize = 128;
/// A TypeScript peer finds a refused login by this text.
pub(crate) fn hidden() -> Fault {
    Fault::FORBIDDEN.because("Forbidden: insufficient permissions to read this document")
}
impl SyncManager {
    pub fn peer(&self, subject: Subject) -> LocalPeer {
        LocalPeer {
            manager: self.clone(),
            subject,
        }
    }
    /// Every later check of the channel uses the stored subject, so it follows
    /// the user to a new key. True if the caller must save the channel. That
    /// commit is guarded by the revision of the channel, so only one of two
    /// users can adopt it, also with two servers.
    async fn authorize(&self, ch: &mut Channel, subject: &Subject) -> Result<bool> {
        self.check_drive(subject, &ch.drive, Some(ch)).await?;
        // As in TypeScript, the first user takes a channel without one.
        let adopts = ch.owner == Subject::default() && subject.address.is_some();
        ensure!(
            adopts || ch.is_owned_by(subject),
            Fault::CHANNEL_OWNER_MISMATCH
        );
        let changed = ch.owner != *subject;
        if changed {
            ch.owner = subject.clone();
            // The new user or key can read other documents.
            ch.memo = Default::default();
        }
        Ok(changed)
    }
    /// The permissions of a drive are gone after its erasure. A channel of the
    /// same user stays open, because the peer still needs the marker.
    async fn check_drive(
        &self,
        subject: &Subject,
        drive: &str,
        known: Option<&Channel>,
    ) -> Result<()> {
        if self.access.read(subject, drive) {
            return Ok(());
        }
        let own = known.is_some_and(|ch| ch.drive == drive && ch.is_owned_by(subject));
        ensure!(
            own && self.reactor.store().is_purged(drive).await?,
            hidden()
        );
        Ok(())
    }
    pub(crate) async fn served(&self, id: &str, subject: &Subject) -> Result<Channel> {
        let mut channel = self.load(Role::Serve, id).await?;
        if self.authorize(&mut channel, subject).await? {
            self.save(&mut channel, Commit::default()).await?;
        }
        Ok(channel)
    }
    pub async fn touch(&self, subject: &Subject, input: Touch) -> Result<Touched> {
        let mut tries = 0;
        loop {
            match self.touch_once(subject, input.clone()).await {
                Err(error) if self.raced(&error, &mut tries).await => {}
                result => return result,
            }
        }
    }
    async fn touch_once(&self, subject: &Subject, input: Touch) -> Result<Touched> {
        let _guard = self.lock(&Role::Serve.key(&input.id)).await;
        let requested = Channel::new(Role::Serve, &input, subject.clone())?;
        let (revision, mut existing) = self.maybe(Role::Serve, &input.id).await?;
        self.check_drive(subject, &requested.drive, existing.as_ref())
            .await?;
        let _entering = self.reactor.enter([door(&requested.drive)])?;
        let before = existing.as_mut().map(Channel::lasting);
        if let Some(ch) = &mut existing {
            self.authorize(ch, subject).await?;
            ensure!(
                ch.collection_id == requested.collection_id && ch.filter == requested.filter,
                "ChannelBindingMismatchError"
            );
        }
        let mut channel = match existing {
            Some(channel) => channel,
            None => {
                let mut channel = requested;
                self.clear_rest(&channel.storage_key(), revision).await?;
                channel.opened_at = self.reactor.store().head().await?;
                channel
            }
        };
        channel.revision = revision;
        channel.negotiate(input.manifest)?;
        self.save_request(&mut channel, before.as_ref()).await?;
        self.settle(&mut channel, false).await?;
        Ok(Touched {
            success: true,
            ack_ordinal: channel.progress.processed,
            manifest: Some(ph_wire::Manifest {
                max_request_bytes: self.max_request,
                ..self.manifest().clone()
            }),
        })
    }
    pub async fn push(
        &self,
        subject: &Subject,
        envelopes: Vec<Envelope>,
        // As in TypeScript, a client can send before it hears of a new manifest.
        // Every operation is checked on its own.
        _peer_manifest_revision: Option<&str>,
    ) -> Result<bool> {
        self.push_from(subject, envelopes.into()).await
    }
    async fn push_from(&self, subject: &Subject, envelopes: Cow<'_, [Envelope]>) -> Result<bool> {
        let Some(first) = envelopes.first() else {
            return Ok(true);
        };
        let id = first.channel_meta.id.clone();
        let (mut tries, mut envelopes) = (0, Some(envelopes));
        loop {
            match self.push_once(subject, &id, &mut envelopes).await {
                Err(error) if self.raced(&error, &mut tries).await => {}
                result => return result,
            }
        }
    }
    /// The envelopes are gone when all of them are stored. Another try then
    /// only applies them.
    async fn push_once(
        &self,
        subject: &Subject,
        id: &str,
        given: &mut Option<Cow<'_, [Envelope]>>,
    ) -> Result<bool> {
        let _guard = self.lock(&Role::Serve.key(id)).await;
        let mut channel = self.served(id, subject).await?;
        let settled = self.settle(&mut channel, false).await;
        let applied = if let Some(envelopes) = given.as_deref() {
            settled?;
            self.settled(&channel)?;
            let _entering = self.reactor.enter([door(&channel.drive)])?;
            let staged = self.stage(&mut channel, envelopes).await?;
            let envelopes = given.take().unwrap_or_default();
            let finished = self.finish(&mut channel, envelopes, staged);
            finished.await.map(drop)
        } else {
            settled.map(drop)
        };
        match applied {
            // The operations are stored, and the next poll continues. A
            // TypeScript client gives them up when it gets an error.
            Err(error) if temporary(&error) => tracing::warn!(
                channel = channel.name,
                "received operations wait for the next poll: {}",
                ph_wire::reason(&error)
            ),
            result => result?,
        }
        Ok(true)
    }
    pub async fn poll(&self, subject: &Subject, input: Poll) -> Result<Page> {
        let mut tries = 0;
        loop {
            match self.poll_once(subject, input.clone()).await {
                Err(error) if self.raced(&error, &mut tries).await => {}
                result => return result,
            }
        }
    }
    async fn poll_once(&self, subject: &Subject, input: Poll) -> Result<Page> {
        let _guard = self.lock(&Role::Serve.key(&input.channel_id)).await;
        let mut channel = self.served(&input.channel_id, subject).await?;
        ensure!(
            input.outbox_latest >= input.outbox_ack,
            "processed position exceeds received position"
        );
        if channel.parts > 0
            && let Err(error) = self.settle(&mut channel, false).await
        {
            tracing::warn!(
                channel = channel.name,
                "received operations still wait: {}",
                ph_wire::reason(&error)
            );
            channel = self.load(Role::Serve, &input.channel_id).await?;
        }
        let mut result = Page {
            envelopes: vec![],
            ack_ordinal: channel.progress.processed,
            has_more: false,
            manifest_revision: Some(self.manifest().revision.clone()),
            peer_manifest_revision: channel.peer.as_ref().map(|m| m.revision.clone()),
            dead_letters: vec![],
        };
        if input.manifest_revision != result.peer_manifest_revision
            && input.manifest_revision != channel.announced
        {
            // A stale request can learn both revisions, never advance mail. An
            // announcement that was too old to replace the held one is current.
            return Ok(result);
        }
        let before = channel.lasting();
        if input.outbox_latest > channel.progress.emitted {
            tracing::warn!(
                channel = channel.name,
                received = input.outbox_latest,
                sent = channel.progress.emitted,
                "the client knows later positions than this server, so it gets everything again"
            );
            channel.restart(input.outbox_latest);
        }
        channel.ack(input.outbox_ack)?;
        channel.last_exchange_at = Some(ph_wire::parse_millis(&ph_wire::timestamp())?);
        for refusal in input.refusals.into_iter().flatten().take(TAKEN_REFUSALS) {
            channel.memo.markers = None;
            if refusal.kind.as_deref() == Some("marker") {
                if refusal.branch == "main"
                    && (channel.marker_acks.remove(&refusal.document_id).is_some()
                        || channel
                            .outbox
                            .iter()
                            .any(|p| p.marker && p.id == refusal.document_id))
                {
                    channel.marker_refusals.insert(refusal.document_id);
                }
                continue;
            }
            if refusal.branch == channel.filter.branch
                && (channel.visible.contains_key(&refusal.document_id)
                    || channel.holds.contains_key(&refusal.document_id))
            {
                channel.refused.insert(refusal.document_id);
            }
        }
        if !channel.dead_letters.is_empty() {
            let shown = self.shown_letters(&mut channel).await?;
            let letters = shown.iter().map(|place| &channel.dead_letters[*place]);
            result.dead_letters = letters.map(|letter| json!(letter)).collect();
        }
        // Only now, because a push can hold the channel for long.
        let work = async {
            let outgoing = self.outgoing(&mut channel).await?;
            self.save_request(&mut channel, Some(&before)).await?;
            Ok::<_, anyhow::Error>(outgoing)
        };
        (result.envelopes, result.has_more) = self.reactor.in_turn(work).await?;
        Ok(result)
    }
    /// The places of the dead letters that the owner of the channel may hear of.
    async fn shown_letters(&self, ch: &mut Channel) -> Result<Arc<Vec<usize>>> {
        let basis = self.basis(ch).await?;
        if let (Some(basis), Some(shown)) = (&basis, &ch.memo.letters)
            && shown.holds(ch, basis)
        {
            return Ok(shown.places.clone());
        }
        let store = self.reactor.store();
        let view = self.reactor.view(ch.owner.clone());
        let mut places = vec![];
        // The group of a document can open again without a trace in the log.
        let mut closed = false;
        for (place, letter) in ch.dead_letters.iter().enumerate() {
            if ch.is_local_report(letter)
                || !self.access.read(&ch.owner, &letter.document_id)
                || ch.is_stale(letter)
            {
                continue;
            }
            // The client itself sent a document that does not exist here.
            let (id, branch) = (&letter.document_id, &letter.branch);
            let visible = letter.error_type == "MARKER_REFUSED"
                || store.document(id, branch, 0, 1).await?.is_empty()
                || {
                    let key = ph_wire::DocumentKey::new(id, branch);
                    let scopes = ph_reactor::unless_closed(view.access(&key).await)?;
                    closed |= scopes.is_none();
                    scopes.is_some_and(|scopes| !scopes.is_empty())
                };
            if visible {
                places.push(place);
            }
        }
        let places = Arc::new(places);
        let basis = basis.filter(|_| !closed);
        ch.memo.letters = basis.map(|basis| basis.shown(ch, places.clone()));
        Ok(places)
    }
}
