//! Whether the servers have each document that the person sees. A drive can be
//! large, so the window asks only for the tiles that it draws, in a task, and
//! one question at a time.
use super::*;
use ph_sync::SyncStatus;
use tokio::sync::oneshot;

type Known = BTreeMap<String, Option<SyncStatus>>;

#[derive(Default)]
pub(super) struct Statuses {
    /// The connections of the open drive.
    channels: Vec<String>,
    known: Known,
    /// The documents of this frame.
    seen: BTreeSet<String>,
    /// Something changed since the last question.
    old: bool,
    question: Option<oneshot::Receiver<Known>>,
}
impl Statuses {
    pub fn change(&mut self) {
        self.old = true;
    }
    /// Start a frame of this drive.
    pub fn open(&mut self, data: &Snapshot) {
        let drive = data.prefs.drive.as_ref();
        let peers = || drive.into_iter().flat_map(|key| rail::peers(data, key));
        if !peers().map(|peer| &peer.id).eq(&self.channels) {
            *self = Self {
                channels: peers().map(|peer| peer.id.clone()).collect(),
                ..Default::default()
            };
        }
        if let Some(question) = &mut self.question {
            match question.try_recv() {
                Ok(known) => {
                    self.known = known;
                    self.question = None;
                }
                Err(oneshot::error::TryRecvError::Closed) => self.question = None,
                Err(oneshot::error::TryRecvError::Empty) => (),
            }
        }
    }
    /// What the window knows about a document that it draws. A document that
    /// no server has or gets has no status.
    pub fn of(&mut self, id: &str) -> Option<SyncStatus> {
        if self.channels.is_empty() {
            return None;
        }
        if !self.seen.contains(id) {
            self.seen.insert(id.into());
        }
        self.known.get(id).copied().flatten()
    }
    /// End the frame: ask for what is not known.
    pub fn ask(&mut self, ctx: &Context, session: &Session) {
        let seen = std::mem::take(&mut self.seen);
        let known = !self.old && seen.iter().all(|id| self.known.contains_key(id));
        if known || seen.is_empty() || self.question.is_some() {
            return;
        }
        self.old = false;
        let (answer, question) = oneshot::channel();
        self.question = Some(question);
        let sync = session.online.borrow().sync.clone();
        let (channels, ctx) = (self.channels.clone(), ctx.clone());
        session.executor.spawn(async move {
            // The strip and the settings show an error of the storage.
            let mut found = sync.statuses_of(&channels, &seen).await.unwrap_or_default();
            let status = |id: String| {
                let status = found.remove(&id);
                (id, status)
            };
            let _ = answer.send(seen.into_iter().map(status).collect());
            ctx.request_repaint();
        });
    }
}

/// The icon of a status, its color and its name.
pub(super) fn look(t: &Tokens, status: SyncStatus) -> (&'static str, Color32, &'static str) {
    match status {
        SyncStatus::Synced => (icon::CHECK_CIRCLE_FILL, t.success, "in sync"),
        SyncStatus::Error => (icon::ERROR, t.destructive, "sync error"),
        SyncStatus::Outgoing | SyncStatus::Incoming | SyncStatus::OutgoingAndIncoming => {
            (icon::SYNCING, t.info, "syncing")
        }
    }
}
