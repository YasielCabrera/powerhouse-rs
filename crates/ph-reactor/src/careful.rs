//! Work that ends the whole program.
//!
//! In a native server a panic ends one task. On a host such as a Worker it
//! ends the program, and so does work that needs too much memory. The work is
//! in the store, so the next start would run it again and end again. A host
//! that says how it [`Restarts`] gets out of this:
//!
//! 1. Each start that finds work which was cut off is counted.
//! 2. From the second one in a row, the reactor is careful. It runs one job at
//!    a time, and writes down which one before it begins.
//! 3. A job that ended the program [`CRASHES`] times fails with
//!    [`Fault::EXECUTOR_CRASHED`], and the others go on. A duty of the host is
//!    [set aside](Reactor::take_set_aside) instead.
//!
//! The platform can also end a healthy program, for example for a new version.
//! That is no crash. But it cannot be told apart from a program that needed too
//! much memory, so work that was running each time fails after [`CUTS`] of
//! them. No job in between may have ended.
//!
//! Work that waits is not to blame for a request that fails beside it. So the
//! host remembers the work that [runs](Restarts::runs) at each moment.
use crate::{DocumentKey, Reactor};
use anyhow::Result;
use ph_store::{Commit, Store};
use ph_wire::Fault;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::{
    collections::{BTreeMap, BTreeSet},
    pin::pin,
    sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError},
};
use tokio::sync::OwnedMutexGuard;

/// Work that ran when the program failed so many times is set aside.
pub const CRASHES: u32 = 2;
/// The same without a sign that the program failed.
pub const CUTS: u32 = 10;
/// The starts in a row with work that was cut off, before one is careful.
const STARTS: u32 = 2;
/// The last ones that were set aside, for the operator.
const KEPT: usize = 20;

const NAMESPACE: &str = "runtime.boot";
const KEY: &str = "state";

/// How the last run of the program ended.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Ending {
    /// As far as the host knows, nothing ran. The reactor looks for jobs that
    /// wait.
    Quiet,
    /// The host was busy with other work, and nobody knows why it ended.
    Cut,
    /// The program itself failed.
    Crash {
        reason: String,
        /// The last work that [`Restarts::runs`] told.
        work: Option<String>,
    },
}
/// A host whose program can end at any time and then starts again.
#[async_trait::async_trait]
pub trait Restarts: Send + Sync + 'static {
    fn last(&self) -> Ending;
    /// Wait until all commits so far survive the end of the program.
    async fn flush(&self) -> Result<()>;
    /// This work runs from now on, or none that is known. Keep it outside of
    /// the program, for [`Ending::Crash`]. A careful reactor tells it whenever
    /// it changes.
    fn runs(&self, work: Option<&str>);
}

/// One kind of work that can be set aside.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Work {
    Job(String),
    Duty(String),
}
impl Work {
    fn name(&self) -> String {
        match self {
            Self::Job(id) => format!("job {id}"),
            Self::Duty(name) => format!("duty {name}"),
        }
    }
    fn parse(name: &str) -> Option<Self> {
        match name.split_once(' ')? {
            ("job", id) => Some(Self::Job(id.into())),
            ("duty", name) => Some(Self::Duty(name.into())),
            _ => None,
        }
    }
}

/// Work that ended the program again and again.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SetAside {
    /// `job` or `duty`.
    pub kind: String,
    /// The ID of the job, or the name of the duty.
    pub name: String,
    pub document_id: Option<String>,
    pub reason: String,
    pub at: String,
}
/// What an operator can read about this.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Crashes {
    /// One job at a time runs now.
    pub careful: bool,
    /// The starts in a row that found work which was cut off.
    pub starts: u32,
    /// The last ones, the newest first.
    pub set_aside: Vec<SetAside>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
struct Notes {
    starts: u32,
    /// The work that was written down and did not end yet.
    trying: BTreeMap<String, Ends>,
    set_aside: Vec<SetAside>,
}
/// How often the program ended while this work was running.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
struct Ends {
    /// It began in the last run of the program, and did not end there.
    began: bool,
    /// The program failed while this ran.
    crashes: u32,
    /// Nobody knows why it ended. The work may be innocent.
    cuts: u32,
}
impl Ends {
    fn verdict(self) -> Option<u32> {
        match self {
            Self { crashes, .. } if crashes >= CRASHES => Some(crashes),
            Self { cuts, .. } if cuts >= CUTS => Some(cuts),
            _ => None,
        }
    }
}
#[derive(Default)]
struct State {
    notes: Notes,
    stored: Notes,
    careful: bool,
    /// What began and did not end.
    running: BTreeSet<Work>,
    /// What the host heard last.
    current: Option<String>,
    /// Duties that this start set aside.
    duties: Vec<String>,
}
pub(crate) struct Careful {
    host: Arc<dyn Restarts>,
    state: Mutex<State>,
    began: tokio::sync::OnceCell<()>,
    /// Only one job runs in careful mode, whatever the number of executors.
    turn: Arc<tokio::sync::Mutex<()>>,
}
/// A job that was written down. Give it back with [`Reactor::leave_job`].
pub(crate) struct Watched(Work, #[allow(dead_code)] OwnedMutexGuard<()>);

impl Careful {
    pub fn new(host: Arc<dyn Restarts>) -> Self {
        Self {
            host,
            state: Mutex::default(),
            began: Default::default(),
            turn: Arc::default(),
        }
    }
    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
    /// Store the notes if they changed. Without any, no record stays.
    async fn save(&self, store: &dyn Store) -> Result<()> {
        let notes = {
            let state = self.state();
            if state.notes == state.stored {
                return Ok(());
            }
            state.notes.clone()
        };
        let mut batch = Commit::default();
        match notes == Notes::default() {
            true => batch.delete(NAMESPACE, KEY),
            false => batch.put(NAMESPACE, KEY, json!(notes)),
        };
        store.commit(batch).await?;
        self.state().stored = notes;
        Ok(())
    }
    /// Write down what begins. A crash can then not undo it.
    async fn enter(&self, store: &dyn Store, work: &Work) -> Result<()> {
        {
            let mut state = self.state();
            if !state.running.insert(work.clone()) {
                return Ok(());
            }
            state.notes.trying.entry(work.name()).or_default().began = true;
        }
        self.save(store).await?;
        self.host.flush().await?;
        self.runs(Some(work.name()));
        Ok(())
    }
    /// Tell the host what runs now. The answer is what ran before.
    fn runs(&self, work: Option<String>) -> Option<String> {
        let mut state = self.state();
        if state.current != work {
            self.host.runs(work.as_deref());
        }
        std::mem::replace(&mut state.current, work)
    }
    /// Run `future`. The host knows `work` while it does something, but not
    /// while it waits.
    async fn watch<T>(
        &self,
        work: impl Fn() -> Option<String>,
        future: impl Future<Output = T>,
    ) -> T {
        let mut future = pin!(future);
        std::future::poll_fn(|context| {
            let before = self.runs(work());
            let answer = future.as_mut().poll(context);
            self.runs(before);
            answer
        })
        .await
    }
    async fn leave(&self, store: &dyn Store, work: &Work) -> Result<()> {
        {
            let mut state = self.state();
            if !state.running.remove(work) {
                return Ok(());
            }
            state.notes.trying.remove(&work.name());
        }
        self.save(store).await
    }
}

impl Reactor {
    /// Look at how the last run ended, before anything runs again. Without a
    /// host that [`Restarts`] this does nothing.
    pub(crate) async fn begin_carefully(&self) -> Result<()> {
        let Some(careful) = &self.0.careful else {
            return Ok(());
        };
        let durable = self.durable();
        let begin = || durable.count_start(careful);
        careful.began.get_or_try_init(begin).await.map(drop)
    }
    async fn count_start(&self, careful: &Careful) -> Result<()> {
        let store = self.store().as_ref();
        let (_, notes) = self.record::<Notes>(NAMESPACE, KEY).await?;
        let mut notes = notes.unwrap_or_default();
        careful.state().stored = notes.clone();
        let ending = careful.host.last();
        let waiting = !store.scan(crate::QUEUE, "", None, 1).await?.is_empty();
        if ending == Ending::Quiet && !waiting && notes.trying.is_empty() {
            notes.starts = 0;
            careful.state().notes = notes;
            return careful.save(store).await;
        }
        notes.starts = notes.starts.saturating_add(1);
        let mut duties = vec![];
        for (name, mut ends) in std::mem::take(&mut notes.trying) {
            if !std::mem::take(&mut ends.began) {
                notes.trying.insert(name, ends);
                continue;
            }
            let crash = match &ending {
                Ending::Crash { reason, work } if work.as_ref() == Some(&name) => Some(reason),
                _ => None,
            };
            match (&ending, crash) {
                (_, Some(_)) => ends.crashes += 1,
                // Something else did it.
                (Ending::Crash { work: Some(_), .. }, _) => {}
                _ => ends.cuts += 1,
            }
            let verdict = ends.verdict();
            let count = verdict.unwrap_or_default();
            let unknown = "no reason is known, perhaps it needs too much memory";
            let reason = crash.map_or(unknown, String::as_str);
            let (kind, name, document_id) = match Work::parse(&name) {
                Some(Work::Job(id)) => {
                    let fault = Fault::EXECUTOR_CRASHED.because(format!(
                        "This job ended the server {count} times, and does not run again: {reason}"
                    ));
                    let Some(key) = self.unfinished(&id).await? else {
                        continue;
                    };
                    if verdict.is_some() && !self.abandon(&id, fault).await? {
                        continue;
                    }
                    ("job", id, Some(key.document_id))
                }
                Some(Work::Duty(name)) => ("duty", name, None),
                None => continue,
            };
            if verdict.is_none() {
                notes.trying.insert(format!("{kind} {name}"), ends);
                continue;
            }
            tracing::error!(
                kind,
                name,
                document = document_id,
                "this work ended the server {count} times and is set aside: {reason}"
            );
            if kind == "duty" {
                duties.push(name.clone());
            }
            let aside = SetAside {
                kind: kind.into(),
                name,
                document_id,
                reason: reason.into(),
                at: ph_wire::timestamp(),
            };
            notes.set_aside.insert(0, aside);
            notes.set_aside.truncate(KEPT);
        }
        let is_careful = notes.starts >= STARTS || !notes.trying.is_empty();
        if is_careful {
            tracing::warn!(
                starts = notes.starts,
                "the server ended again during its work, so it runs one job at a time"
            );
        }
        {
            let mut state = careful.state();
            (state.notes, state.careful) = (notes, is_careful);
            state.duties = duties;
        }
        careful.save(store).await?;
        careful.host.flush().await
    }
    /// Call this before a job runs. In careful mode the host then knows it, also
    /// after a crash.
    pub(crate) async fn enter_job(&self, id: &str) -> Result<Option<Watched>> {
        let Some(careful) = &self.0.careful else {
            return Ok(None);
        };
        if !careful.state().careful {
            return Ok(None);
        }
        let turn = careful.turn.clone().lock_owned().await;
        let work = Work::Job(id.into());
        careful
            .enter(self.durable().store().as_ref(), &work)
            .await?;
        Ok(Some(Watched(work, turn)))
    }
    pub(crate) async fn leave_job(&self, job: Watched) -> Result<()> {
        match &self.0.careful {
            Some(careful) => careful.leave(self.durable().store().as_ref(), &job.0).await,
            None => Ok(()),
        }
    }
    /// Run a turn of a job. In careful mode the turn fills `job` before it
    /// begins with the work.
    pub(crate) async fn watch_job<T>(
        &self,
        job: &OnceLock<Watched>,
        turn: impl Future<Output = T>,
    ) -> T {
        match &self.0.careful {
            Some(careful) => {
                let work = || job.get().map(|job| job.0.name());
                careful.watch(work, turn).await
            }
            None => turn.await,
        }
    }
    /// Whether the last starts ended during their work. A host then runs one
    /// duty at a time.
    pub fn is_careful(&self) -> bool {
        let careful = self.0.careful.as_ref();
        careful.is_some_and(|careful| careful.state().careful)
    }
    /// Run one pass of a duty of the host. In careful mode the next start knows
    /// which one ended the program.
    pub async fn watch_duty<T>(&self, name: &str, pass: impl Future<Output = T>) -> Result<T> {
        let Some(careful) = self.0.careful.as_ref().filter(|_| self.is_careful()) else {
            return Ok(pass.await);
        };
        let durable = self.durable();
        let (store, work) = (durable.store().as_ref(), Work::Duty(name.into()));
        let run = async {
            careful.enter(store, &work).await?;
            anyhow::Ok(pass.await)
        };
        // Nothing runs before the note is safe.
        let began = || careful.state().running.contains(&work).then(|| work.name());
        let answer = careful.watch(began, run).await?;
        careful.leave(store, &work).await?;
        Ok(answer)
    }
    /// Run work that a duty began and that goes on in a task of its own. If this
    /// ends the program while [`watch_duty`](Self::watch_duty) waits for it, the
    /// duty is to blame.
    pub async fn watch_rest<T>(&self, name: &str, work: impl Future<Output = T>) -> T {
        let Some(careful) = &self.0.careful else {
            return work.await;
        };
        let duty = Work::Duty(name.into());
        let began = || careful.state().running.contains(&duty).then(|| duty.name());
        careful.watch(began, work).await
    }
    /// The duties that this start set aside. Each is told once.
    pub fn take_set_aside(&self) -> Vec<String> {
        let careful = self.0.careful.as_ref();
        careful.map_or_else(Vec::new, |careful| {
            std::mem::take(&mut careful.state().duties)
        })
    }
    /// All work that was due is done, and the program is still there.
    pub async fn settled(&self) -> Result<()> {
        let Some(careful) = &self.0.careful else {
            return Ok(());
        };
        {
            let mut state = careful.state();
            if !state.running.is_empty() {
                return Ok(());
            }
            state.careful = false;
            state.notes.starts = 0;
            state.notes.trying.clear();
        }
        careful.save(self.durable().store().as_ref()).await
    }
    /// What ended this program. `None` on a host where nothing can.
    pub fn crashes(&self) -> Option<Crashes> {
        let state = self.0.careful.as_ref()?.state();
        Some(Crashes {
            careful: state.careful,
            starts: state.notes.starts,
            set_aside: state.notes.set_aside.clone(),
        })
    }
    /// The document of a job that did not end yet.
    async fn unfinished(&self, id: &str) -> Result<Option<DocumentKey>> {
        let (_, job) = self.record::<crate::Job>(crate::JOB, id).await?;
        let waits = job.filter(|job| !job.status.finished());
        Ok(waits.map(|job| job.key()))
    }
}
