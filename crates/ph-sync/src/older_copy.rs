//! A server that goes on with an older copy of its data. Its clients know later
//! positions of their channels than the copy has. The server can lack edits that
//! it confirmed, and no client sends them again by itself: some of them can
//! belong to documents that were erased after the copy was made.
use crate::{Channel, Role, SyncManager};
use anyhow::Result;
use ph_store::Commit;
use ph_wire::Positions;
use serde::{Deserialize, Serialize};

/// The channels that one read of the store returns.
const PAGE: u32 = 512;

/// What a person can do about it. The log, the inspector and the lists have it.
const SERVER: &str = "OlderCopyError: this server has an older copy of its data than this client knows, so it can lack edits that it confirmed. On a Rust peer that has them, run \"ph-rs sync --channel <new ID> <link>\". Then end this notice for all clients with syncAcceptOlderCopy";
const CLIENT: &str = "OlderCopyError: the server has an older copy of its data than before, so it can lack edits that it confirmed. If this peer has them, send them with \"ph-rs sync --channel <new ID> <link>\"";

/// Of the client if this side is the server, and what the server said if not.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct OlderCopy {
    /// Nothing is wrong now. An administrator reset the channel, or the server
    /// met this client for the first time.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    settled: bool,
    /// The client did not hear yet that nothing is wrong any more.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    untold: bool,
    /// The last position that the client knew when it met this server, or when
    /// the server noticed something. None if the client did not tell it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    received: Option<u64>,
    /// The last confirmed position that the client knew. It repeats this until
    /// it sends something new.
    confirmed: u64,
}

impl Channel {
    /// What is wrong with the whole channel, and the command for it.
    pub fn notice(&self) -> Option<&'static str> {
        let known = self.older_copy.filter(|known| !known.settled);
        known.map(|_| match self.role {
            Role::Serve => SERVER,
            Role::Request => CLIENT,
        })
    }
    /// What this client knows of the server.
    pub(crate) fn positions(&self) -> Positions {
        Positions {
            received: self.progress.seen,
            confirmed: self.progress.acknowledged,
        }
    }
    /// The client had another channel before, here or in the store of another
    /// server.
    pub(crate) fn begin(&mut self, client: Positions) {
        self.older_copy = Some(OlderCopy {
            settled: true,
            untold: false,
            received: Some(client.received),
            confirmed: client.confirmed,
        });
    }
    /// Compare what a client knows with the state of this server. True if this
    /// is news.
    pub(crate) fn compare(&mut self, client: Positions) -> bool {
        let known = self.older_copy.unwrap_or_default();
        let (sent, applied) = (self.progress.emitted, self.progress.processed);
        let received = known.received.unwrap_or_default();
        // Without a first meeting, the client can know another channel, which
        // the server removed while nobody used it. Then this one is empty.
        let is_met = known.received.is_some();
        let is_later = (is_met || sent > 0) && client.received > sent.max(received)
            || (is_met || applied > 0) && client.confirmed > applied.max(known.confirmed);
        if !is_later {
            return false;
        }
        let is_news = self.notice().is_none();
        self.older_copy = Some(OlderCopy {
            settled: false,
            untold: false,
            received: Some(client.received.max(received)),
            confirmed: client.confirmed.max(known.confirmed),
        });
        if is_news {
            tracing::warn!(channel = self.name, "{SERVER}");
        }
        is_news
    }
    /// The server says this with each touch.
    pub(crate) fn hear_older_copy(&mut self, is_older: bool) {
        if is_older && self.older_copy.is_none() {
            tracing::warn!(channel = self.name, "{CLIENT}");
        }
        self.older_copy = is_older.then(OlderCopy::default);
    }
    pub(crate) fn settle_older_copy(&mut self) {
        if let (Role::Serve, Some(known)) = (self.role, &mut self.older_copy) {
            known.untold |= !known.settled;
            known.settled = true;
        }
    }
    /// The next poll asks the client to touch the channel, and the touch tells
    /// it about the end.
    pub(crate) fn has_untold_end(&self) -> bool {
        self.older_copy.is_some_and(|known| known.untold)
    }
    pub(crate) fn hear_end(&mut self) {
        if let Some(known) = &mut self.older_copy {
            known.untold = false;
        }
    }
}

impl SyncManager {
    /// End the notice of each client of this drive, or of all clients. Nothing
    /// is sent again. Returns how many clients had one. A channel with an error
    /// does not stop the others.
    pub async fn settle_older_copies(&self, drive: Option<&str>) -> Result<usize> {
        let (mut count, mut after, mut failed) = (0, None, None);
        while let Some(page) = self.states_page(&mut after, PAGE).await? {
            let concerned = page.iter().filter(|ch| {
                let is_client = ch.role == Role::Serve && ch.notice().is_some();
                is_client && drive.is_none_or(|drive| ch.drive == drive)
            });
            for ch in concerned {
                match self.settle_one(&ch.id).await {
                    Ok(done) => count += usize::from(done),
                    Err(error) => failed = failed.or(Some(error)),
                }
            }
        }
        failed.map_or(Ok(count), Err)
    }
    async fn settle_one(&self, id: &str) -> Result<bool> {
        let mut tries = 0;
        loop {
            let _guard = self.lock(&Role::Serve.key(id)).await;
            let (_, Some(mut ch)) = self.maybe(Role::Serve, id).await? else {
                return Ok(false);
            };
            if ch.notice().is_none() {
                return Ok(false);
            }
            ch.settle_older_copy();
            match self.save(&mut ch, Commit::default()).await {
                Err(error) if self.raced(&error, &mut tries).await => {}
                result => return result.map(|()| true),
            }
        }
    }
}
