//! Whether this process can write to its store.
use ph_sdk::CancellationToken;
use tokio::sync::watch;

/// Whether this process can write to its store.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Writer {
    #[default]
    Ready,
    /// The store gives no answer. The process asks again on its own.
    Waiting,
    /// Another process was the writer, so this one never writes again.
    Taken,
    /// The store works again only after it is opened again, if at all.
    Broken,
}

pub(crate) struct Writing {
    pub lost: CancellationToken,
    pub regained: watch::Receiver<u64>,
    pub state: watch::Receiver<Writer>,
    /// Without them, somebody who waits for a change gets an error.
    _senders: Option<(watch::Sender<u64>, watch::Sender<Writer>)>,
}
/// The end of a runtime also ends its right to write.
impl Drop for Writing {
    fn drop(&mut self) {
        self.lost.cancel();
    }
}
impl Writing {
    /// There is no other writer, so nothing changes.
    pub fn alone() -> Self {
        let (outages, regained) = watch::channel(0);
        let (writer, state) = watch::channel(Writer::Ready);
        Self {
            lost: CancellationToken::new(),
            regained,
            state,
            _senders: Some((outages, writer)),
        }
    }
    /// Something else sends the changes.
    #[cfg(feature = "native")]
    pub fn with(
        lost: CancellationToken,
        regained: watch::Receiver<u64>,
        state: watch::Receiver<Writer>,
    ) -> Self {
        Self {
            lost,
            regained,
            state,
            _senders: None,
        }
    }
}
