//! The messages between the server and one place that runs code: a process of
//! Node, or an isolate of a platform. The messages are the same for both.
use super::Connection;
use crate::Result;
use anyhow::{Context, ensure};
use ph_model_js::LastErrors;
use ph_sdk::CancellationToken;
use serde_json::Value;
use std::{
    collections::HashMap,
    sync::{
        Arc, Mutex, MutexGuard, OnceLock, PoisonError,
        atomic::{AtomicU64, Ordering},
    },
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc};

/// The least memory that a waiting service call counts for.
const CALL_BYTES: usize = 2048;

/// A message to the code. A pipe only needs the text.
pub struct Frame {
    /// The request that it belongs to.
    pub request: u64,
    pub kind: Kind,
    /// One value of JSON.
    pub text: Vec<u8>,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Request,
    /// The answer to the service call with this number.
    Answer(u64),
    /// Nobody waits for the request any more.
    Cancel,
}
pub(crate) enum Packet {
    Call(Value, OwnedSemaphorePermit),
    /// The number of a service call that found no memory to wait in.
    Overflow(u64),
    Answer(Value),
}
pub(crate) struct Route {
    pub packets: mpsc::UnboundedSender<Packet>,
    /// It belongs to a subscription, or to listeners.
    pub stream: bool,
    /// The number of the subscription.
    pub subscription: Option<u64>,
    pub part: u32,
    /// The memory for the calls of its part that wait.
    pub queued: Arc<Semaphore>,
}
type Table = HashMap<u64, Route>;
#[derive(Clone, Default)]
pub(crate) struct Routes(Arc<Mutex<Table>>);
impl Routes {
    pub fn lock(&self) -> MutexGuard<'_, Table> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
    /// Give a call or an answer of the code to its request. `length` is the
    /// size of its text.
    pub fn give(&self, id: u64, packet: Value, length: usize) -> Result<()> {
        let call = packet["call"].as_u64();
        let route = {
            let mut table = self.lock();
            if call.is_some() {
                let route = table.get(&id);
                route.map(|route| (route.packets.clone(), route.queued.clone()))
            } else {
                let route = table.remove(&id);
                route.map(|route| (route.packets, route.queued))
            }
        };
        let Some((tx, queued)) = route else {
            // A listener can work for longer than its part.
            ensure!(call.is_some(), "unexpected extension response id");
            return Ok(());
        };
        // A request has one answer. It may have any number of calls at once,
        // so only these share a limit, and only the request over it fails.
        let packet = if let Some(call) = call {
            let size = length.max(CALL_BYTES) as u32;
            match queued.try_acquire_many_owned(size) {
                Ok(permit) => Packet::Call(packet, permit),
                Err(_) => Packet::Overflow(call),
            }
        } else {
            Packet::Answer(packet)
        };
        // The host may have dropped the request.
        let _ = tx.send(packet);
        Ok(())
    }
}

/// What the requests need of the place that runs their code.
pub(crate) struct Wire {
    /// The most bytes of one message.
    pub limit: usize,
    sequence: AtomicU64,
    pub routes: Routes,
    pub writer: mpsc::Sender<Frame>,
    /// Tells the place to end.
    pub stop: CancellationToken,
    /// The place has ended.
    pub ended: CancellationToken,
    /// Why it ended, unless the host closed it.
    pub reason: Arc<OnceLock<String>>,
    pub last_errors: LastErrors,
}
impl Wire {
    /// The receiver gets the messages for the code.
    pub fn new(limit: usize, last_errors: LastErrors) -> (Self, mpsc::Receiver<Frame>) {
        let (writer, frames) = mpsc::channel(32);
        let wire = Self {
            limit,
            sequence: AtomicU64::new(0),
            routes: Routes::default(),
            writer,
            stop: CancellationToken::new(),
            ended: CancellationToken::new(),
            reason: Default::default(),
            last_errors,
        };
        (wire, frames)
    }
    /// A number for a request, which no other request of the place has.
    pub fn number(&self) -> u64 {
        self.sequence.fetch_add(1, Ordering::Relaxed) + 1
    }
    pub fn alive(&self) -> bool {
        !self.stop.is_cancelled() && !self.writer.is_closed()
    }
}

/// The place that runs the code of one or more connections.
#[async_trait::async_trait]
pub(crate) trait Place: Send + Sync + 'static {
    fn wire(&self) -> &Wire;
    /// What it is, in an error.
    fn noun(&self) -> &'static str;
    /// End the place, because it did not stop this request.
    fn retire(&self, request: u64);
    /// A part closes, and the place ends with its last one. Returns whether
    /// the place did not end already.
    fn leaves(&self, part: u32) -> bool;
    /// Whether it was the last one.
    fn left(&self, part: u32) -> bool;
    /// Wait until the place may work. It works for as long as the answer stays.
    async fn turn(&self) -> Result<Box<dyn std::any::Any + Send>> {
        Ok(Box::new(()))
    }
    /// Wait for the end. Returns whether another part can have caused it.
    #[cfg(feature = "native")]
    async fn ended_by_another(&self, part: u32) -> bool;
}

/// The number of a call or an answer in the text of the code.
pub(crate) fn number(packet: &Value) -> Result<u64> {
    packet["id"].as_u64().context("missing response id")
}

/// A connection that stays open for a call.
pub(crate) trait Held: std::ops::Deref<Target = Arc<Connection>> + Send + Sync {}
impl<T: std::ops::Deref<Target = Arc<Connection>> + Send + Sync> Held for T {}
