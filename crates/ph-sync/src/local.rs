//! Symmetric Powerhouse local channels. A broker owns the port and authenticates
//! the other end before granting it the local user's replication privileges.
//! Neither peers nor ports receive a reference to the database.
use crate::{Channel, Envelope, Filter, Manifest, Remote, Role, SyncManager};
use anyhow::{Context, Result, ensure};
use ph_store::Commit;
use ph_wire::validate_name;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::sync::Arc;
use tokio::sync::Mutex;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(
    tag = "kind",
    rename_all = "lowercase",
    rename_all_fields = "camelCase"
)]
pub enum LocalMessage {
    Hello {
        channel_id: String,
        collection_id: String,
        filter: Filter,
        since_ordinal: u64,
        manifest: Option<Box<Manifest>>,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        reply: bool,
    },
    Push {
        channel_id: String,
        envelopes: Vec<Envelope>,
    },
    Ack {
        channel_id: String,
        ack_ordinal: u64,
    },
    Resend {
        channel_id: String,
        since_ordinal: u64,
    },
}
impl LocalMessage {
    /// Strip host-only error and context information before a structured clone.
    pub fn transport_value(&self) -> Value {
        if let Self::Push {
            channel_id,
            envelopes,
        } = self
        {
            return json!({"kind":"push","channelId":channel_id,
                "envelopes":envelopes.iter().map(Envelope::transport_value).collect::<Vec<_>>()});
        }
        json!(self)
    }
}
#[derive(Default, Clone)]
struct Port {
    peer: Option<String>,
    in_flight: Option<u64>,
    scanned: Option<u64>,
}

/// One connection to a trusted local replica. Re-open with a stable remote id
/// and binding to resume the original durable queue. Drop the handle to detach.
/// Explicit unlink uses `SyncManager::remove` after the transport stops.
#[derive(Clone)]
pub struct LocalChannel {
    manager: SyncManager,
    id: String,
    binding: String,
    current: Arc<Mutex<Port>>,
}

impl LocalChannel {
    pub async fn open(
        manager: &SyncManager,
        remote: &Remote,
        peer_id: &str,
        channel_name: &str,
    ) -> Result<Self> {
        validate_name(peer_id)?;
        validate_name(channel_name)?;
        let binding = format!("port:{}", ph_wire::digest(&json!([peer_id, channel_name]))?);
        let channel = manager.register(remote, Some(binding.clone())).await?;
        ensure!(
            channel.name == remote.name && channel.owner == manager.reactor().subject(),
            "ChannelBindingMismatchError"
        );
        Ok(Self {
            manager: manager.clone(),
            id: remote.id.clone(),
            binding,
            current: Default::default(),
        })
    }
    async fn state(&self) -> Result<Channel> {
        let state = self.manager.load(Role::Request, &self.id).await?;
        ensure!(
            state.source.as_ref() == Some(&self.binding)
                && state.owner == self.manager.reactor().subject(),
            "ChannelBindingMismatchError"
        );
        Ok(state)
    }
    fn greeting(&self, ch: &Channel, reply: bool) -> LocalMessage {
        LocalMessage::Hello {
            channel_id: ch.id.clone(),
            collection_id: ch.collection_id.clone(),
            filter: ch.filter.clone(),
            since_ordinal: ch.progress.processed,
            manifest: Some(Box::new(self.manager.manifest().clone())),
            reply,
        }
    }
    pub async fn hello(&self) -> Result<LocalMessage> {
        let _guard = self.manager.lock(&Role::Request.key(&self.id)).await;
        let mut state = self.state().await?;
        self.manager.resume_inbox(&mut state, false).await?;
        Ok(self.greeting(&state, false))
    }
    pub async fn resend(&self) -> Result<LocalMessage> {
        let ch = self.state().await?;
        Ok(LocalMessage::Resend {
            channel_id: ch.id,
            since_ordinal: ch.progress.processed,
        })
    }
    /// Call on a local change, including while a previous write is in flight.
    /// One outstanding page bounds memory until its acknowledgement arrives.
    pub async fn flush(&self) -> Result<Vec<LocalMessage>> {
        self.step(None).await
    }
    pub async fn receive(&self, message: LocalMessage) -> Result<Vec<LocalMessage>> {
        self.step(Some(message)).await
    }
    async fn step(&self, message: Option<LocalMessage>) -> Result<Vec<LocalMessage>> {
        let mut port = self.current.lock().await;
        let mut next = port.clone();
        let mut replies = Vec::new();
        let _guard = self.manager.lock(&Role::Request.key(&self.id)).await;
        let mut ch = self.state().await?;
        let mut dirty = message.is_some();
        let mut outbound = false;
        match message {
            Some(LocalMessage::Hello {
                channel_id,
                collection_id,
                mut filter,
                since_ordinal,
                manifest,
                reply,
            }) => {
                validate_name(&channel_id)?;
                if filter.branch.is_empty() {
                    filter.branch = ch.filter.branch.clone();
                }
                ensure!(
                    collection_id == ch.collection_id && filter == ch.filter,
                    "ChannelBindingMismatchError"
                );
                if reply {
                    ensure!(
                        next.peer.as_ref().is_none_or(|p| p == &channel_id),
                        "LocalPeerMismatch"
                    );
                }
                ch.ack(since_ordinal)?;
                let manifest = manifest.map(|manifest| *manifest);
                let changed = ch.peer != manifest;
                ch.negotiate(manifest)?;
                next.peer = Some(channel_id);
                if !reply {
                    replies.push(self.greeting(&ch, true));
                    next.in_flight = None;
                }
                outbound = changed || !reply || next.scanned.is_none();
            }
            Some(LocalMessage::Push {
                channel_id,
                mut envelopes,
            }) => {
                check_peer(&next, &channel_id)?;
                ensure!(!envelopes.is_empty(), "EmptyEnvelopesError");
                // Channel ids are independently assigned. Check the source
                // before mapping the envelope onto the local durable queue.
                for envelope in &mut envelopes {
                    ensure!(envelope.channel_meta.id == channel_id, "LocalPeerMismatch");
                    envelope.channel_meta.id.clone_from(&ch.id);
                }
                self.manager.accept_page(&mut ch, envelopes.into()).await?;
                replies.push(LocalMessage::Ack {
                    channel_id: self.id.clone(),
                    ack_ordinal: ch.progress.processed,
                });
            }
            Some(LocalMessage::Ack {
                channel_id,
                ack_ordinal,
            }) => {
                check_peer(&next, &channel_id)?;
                ch.ack(ack_ordinal)?;
            }
            Some(LocalMessage::Resend {
                channel_id,
                since_ordinal,
            }) => {
                check_peer(&next, &channel_id)?;
                ch.ack(since_ordinal)?;
                next.in_flight = None;
                outbound = true;
            }
            None => {}
        }
        if next
            .in_flight
            .is_some_and(|t| t <= ch.progress.acknowledged)
        {
            next.in_flight = None;
            outbound = true;
        }
        if next.peer.is_some() && next.in_flight.is_none() {
            let head = self.manager.reactor().store().head().await?;
            if outbound || next.scanned != Some(head) {
                let (envelopes, more) = self.manager.outgoing(&mut ch, 0).await?;
                next.scanned = (!more).then_some(head);
                if !envelopes.is_empty() {
                    let last = envelopes
                        .iter()
                        .flat_map(Envelope::rows)
                        .map(|r| r.context.ordinal)
                        .max()
                        .context("empty local page")?;
                    next.in_flight = Some(last);
                    replies.push(LocalMessage::Push {
                        channel_id: self.id.clone(),
                        envelopes,
                    });
                }
                dirty = true;
            }
        }
        if dirty {
            ch.last_exchange_at = Some(ph_wire::parse_millis(&ph_wire::timestamp())?);
            self.manager.save(&mut ch, Commit::default()).await?;
        }
        *port = next;
        Ok(replies)
    }
}
fn check_peer(state: &Port, id: &str) -> Result<()> {
    ensure!(state.peer.as_deref() == Some(id), "LocalPeerMismatch");
    Ok(())
}
