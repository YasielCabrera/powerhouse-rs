//! The calls to the guest that are on their way. Each processor of a factory
//! has at most one, and a slow one must not hold up the others. So a call can
//! take longer than the page that began it.
//!
//! The task of the pass runs the calls next to its other work, see
//! [`Calls::during`]. A task of their own would lose what belongs to the pass,
//! such as its turn in a group of servers. A read of the store also never waits
//! for a call that stands still.
use crate::{GuestEnded, HandlerFailed, Processor, Result, Value};
use anyhow::Context;
use futures::{StreamExt, stream::FuturesUnordered};
use ph_rt::time::Instant;
use ph_sdk::DocumentKey;
use ph_store::Lease;
use std::{
    collections::{BTreeMap, VecDeque},
    sync::Arc,
    time::Duration,
};
use tokio::sync::{OwnedMutexGuard, mpsc};

/// How many processors of one factory work at once. A package has few
/// connections to its database, and a Worker has little memory. A call gives its
/// place back at its deadline at the latest.
pub(crate) const PLACES: usize = if cfg!(target_arch = "wasm32") { 2 } else { 4 };
/// How long the others wait for a call before they go on without it.
pub(crate) const PATIENCE: Duration = Duration::from_millis(250);

/// A drive and the slot of one of its processors. Without a slot, it is about
/// all processors of the drive.
pub(crate) type Id = (String, String);

/// What a call is for.
pub(crate) enum Work {
    Open {
        header: Value,
    },
    /// The purge with this ordinal.
    Purge(u64),
    /// Old operations of a document, up to `through`.
    Earlier {
        document: DocumentKey,
        through: u64,
    },
    /// The operations after `from`, up to `through`.
    Batch {
        from: u64,
        through: u64,
    },
    /// The deletion of the drive, with this ordinal.
    Removal(u64),
    Close,
}
pub(crate) struct Flight {
    pub work: Work,
    /// Kept for a second try.
    pub request: Arc<Value>,
    /// The operations in it.
    pub count: usize,
    pub limit: Duration,
    pub began: Instant,
    /// The position of the processor, and its run. The answer counts only while
    /// both are the same.
    pub at: u64,
    pub run: (u64, u64),
    /// The guest ended in its first try, so this one is without the others.
    pub second: bool,
    /// It was sent a second time after a conflict in its tables, or because its
    /// processor object still worked.
    pub again: bool,
    /// The processor object that works for it, see [`crate::records::Descriptor`].
    pub object: Option<String>,
    /// Others were open at the same time, so they can be why it took too long.
    pub shared: bool,
}
pub(crate) enum Answer {
    Value(Value),
    /// The handler threw.
    Failed(String),
    /// The processor object still works for a call that has this name for it.
    Busy {
        message: String,
        object: String,
    },
    Conflict(String),
    /// The guest ended meanwhile.
    Ended(String),
    /// `answers` tells whether the guest still answered another question.
    Overdue {
        message: String,
        answers: bool,
    },
    /// The host cannot run it now.
    Refused(anyhow::Error),
}

struct Call {
    processor: Arc<dyn Processor>,
    id: Id,
    request: Arc<Value>,
    limit: Duration,
}
impl Call {
    async fn run(self) -> (Id, Answer) {
        let answer = self.ask().await.unwrap_or_else(Answer::Refused);
        (self.id, answer)
    }
    async fn ask(&self) -> Result<Answer> {
        let host = self.processor.factory()?;
        let host = host.context("the processor has no factory")?;
        host.ready().await?;
        let limit = self.limit;
        let answer = host.request(Value::clone(&self.request), limit);
        tokio::pin!(answer);
        let answer = match crate::deadline(limit, &mut answer).await {
            Some(answer) => answer,
            None => {
                // The call is still open, because its end can end the guest.
                return Ok(Answer::Overdue {
                    message: format!("processor deadline of {limit:?} exceeded"),
                    answers: host.answers().await,
                });
            }
        };
        let answer = match answer {
            Ok(answer) => answer,
            Err(error) if error.is::<HandlerFailed>() => {
                return Ok(Answer::Failed(error.to_string()));
            }
            Err(error) if error.is::<GuestEnded>() => {
                return Ok(Answer::Ended(error.to_string()));
            }
            Err(error) => return Err(error),
        };
        let Some(message) = answer["error"].as_str().map(str::to_owned) else {
            return Ok(Answer::Value(answer));
        };
        if answer["conflict"] == true {
            return Ok(Answer::Conflict(message));
        }
        Ok(match answer["busy"].as_str().map(str::to_owned) {
            Some(object) => Answer::Busy { message, object },
            None => Answer::Failed(message),
        })
    }
}

/// Runs the calls of an [`Air`].
pub(crate) struct Calls {
    begun: mpsc::UnboundedReceiver<Call>,
    answers: mpsc::UnboundedSender<(Id, Answer)>,
}
impl Calls {
    /// Run the calls until `work` is done. A call that is still open then ends.
    pub async fn during<T>(mut self, work: impl Future<Output = T>) -> T {
        let mut calls = FuturesUnordered::new();
        tokio::pin!(work);
        loop {
            tokio::select! {
                biased;
                result = &mut work => return result,
                Some(call) = self.begun.recv() => calls.push(call.run()),
                Some(answer) = calls.next() => {
                    // The work can only be gone together with this.
                    let _ = self.answers.send(answer);
                }
            }
        }
    }
}

/// The calls of one pass, and what the pass keeps while some of them are open.
pub(crate) struct Air {
    calls: mpsc::UnboundedSender<Call>,
    answers: mpsc::UnboundedReceiver<(Id, Answer)>,
    /// They came, and nobody has looked at them yet.
    landed: VecDeque<(Id, Answer)>,
    flights: BTreeMap<Id, Flight>,
    /// They could not run, and wait for this time.
    pub paused: BTreeMap<Id, Instant>,
    /// The last time that a call ended or blocked the guest for the others.
    pub blamed: Option<Instant>,
    /// None waits for every call.
    pub patience: Option<Duration>,
    pub exclusive: Option<OwnedMutexGuard<()>>,
    pub lease: Option<Lease>,
    /// When the lease was last known to be fresh.
    pub renewed: Instant,
}
impl Air {
    pub fn new(patience: Option<Duration>) -> (Self, Calls) {
        let (calls, begun) = mpsc::unbounded_channel();
        let (sender, answers) = mpsc::unbounded_channel();
        let air = Self {
            calls,
            answers,
            landed: VecDeque::new(),
            flights: BTreeMap::new(),
            paused: BTreeMap::new(),
            blamed: None,
            patience,
            exclusive: None,
            lease: None,
            renewed: Instant::now(),
        };
        let calls = Calls {
            begun,
            answers: sender,
        };
        (air, calls)
    }
    pub fn begin(&mut self, processor: &Arc<dyn Processor>, id: Id, mut flight: Flight) {
        flight.began = Instant::now();
        flight.shared = !self.flights.is_empty();
        for other in self.flights.values_mut() {
            other.shared = true;
        }
        let call = Call {
            processor: processor.clone(),
            id: id.clone(),
            request: flight.request.clone(),
            limit: flight.limit,
        };
        self.flights.insert(id, flight);
        // It runs as long as this.
        let _ = self.calls.send(call);
    }
    /// The calls without an answer, or with one that nobody has looked at.
    pub fn count(&self) -> usize {
        self.flights.len()
    }
    /// The calls without an answer.
    pub fn open(&mut self) -> usize {
        self.collect();
        self.flights.len() - self.landed.len()
    }
    pub fn has_landed(&mut self) -> bool {
        self.collect();
        !self.landed.is_empty()
    }
    /// Whether the call that is open must not share the guest.
    pub fn is_alone(&self) -> bool {
        self.flights.values().any(|flight| flight.second)
    }
    pub fn is_paused(&self, id: &Id) -> bool {
        let until = self.paused.get(id);
        until.is_some_and(|until| *until > Instant::now())
    }
    pub fn flies(&self, id: &Id) -> bool {
        self.flights.contains_key(id)
    }
    /// Whether this processor object works for one of the calls.
    pub fn uses(&self, object: &str) -> bool {
        let mut flights = self.flights.values();
        flights.any(|flight| flight.object.as_deref() == Some(object))
    }
    pub fn ids(&self) -> Vec<Id> {
        self.flights.keys().cloned().collect()
    }
    fn collect(&mut self) {
        while let Ok(answer) = self.answers.try_recv() {
            self.landed.push_back(answer);
        }
    }
    /// The oldest answer that nobody has looked at.
    pub fn take(&mut self) -> Option<(Id, Flight, Answer)> {
        self.collect();
        let (id, answer) = self.landed.pop_front()?;
        let flight = self.flights.remove(&id)?;
        Some((id, flight, answer))
    }
    /// Wait for one more answer. The wait can be given up.
    pub async fn landing(&mut self) {
        match self.answers.recv().await {
            Some(answer) => self.landed.push_back(answer),
            None => std::future::pending().await,
        }
    }
}
