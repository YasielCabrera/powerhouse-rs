//! A drive moves from this object to another one of the same server.
//!
//! The old object does all the work, step by step, and notes in its store how
//! far it is. Each step can be repeated, so either object can end at any
//! moment. The new object hides what arrives until it has everything:
//!
//! 1. The files go over, which can take long. Clients work as before.
//! 2. The drive takes no writes. A client gets status 503 and repeats them.
//! 3. The operations go over as they are, and the new object derives the rest.
//! 4. The old object hides the drive, and then the new one shows it. This is
//!    the only moment in which nobody can read it.
//! 5. The old object forgets the documents.
//!
//! Until step 4 an error leaves everything as it was, and the new object
//! forgets what it has.
use crate::{
    objects::{Objects, about_move},
    packages::Packages,
};
use anyhow::{Context, Result, ensure};
use ph_api::{FieldRequest, Host, Moving, RequestContext, Subgraph};
use ph_attachments::{FilePlace, Named, Service, UPLOADS};
use ph_extensions::{Arrival, DrivePlace, Runner};
use ph_rt::{
    duty::{Budget, Duty, Next, Place},
    time::{Instant, sleep},
};
use ph_sdk::DocumentKey;
use ph_sdk::reactor::{Part, Taken, is_outage};
use ph_store::{Commit, StoreError};
use ph_wire::{Fault, Operation};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    time::Duration,
};

/// The drives that leave this object, and those that come.
const LEAVING: &str = "runtime.leaving";
const ARRIVING: &str = "runtime.arriving";
/// The time for a usual step in the other object, and for one that copies a
/// file or reads the whole drive.
const PATIENCE: Duration = Duration::from_secs(30);
const LONG: Duration = Duration::from_secs(600);
/// How long the drive may take no writes while nothing goes over.
const FENCE: Duration = Duration::from_secs(25);
const LOOK: Duration = Duration::from_millis(10);
/// After so many errors in a row the move ends, if it still can.
const TRIES: u32 = 8;
/// The documents and the bytes of one step.
const STEP: usize = 64;
const STEP_BYTES: usize = 4 * 1024 * 1024;
/// A list of documents has to fit into one record of the platform.
const LIST: usize = 1024 * 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
enum Stage {
    /// The drive is in use, and its files go over.
    Preparing,
    /// It takes no writes.
    Copying,
    /// Nobody sees it.
    Switching,
    /// The other object has it.
    Cleaning,
    /// It stays here. The other object still has to forget it.
    Undoing,
    /// It stayed here, for the reason in `error`.
    Failed,
}
impl Stage {
    fn moving(self) -> Option<Moving> {
        match self {
            Self::Copying => Some(Moving::Leaving),
            Self::Switching => Some(Moving::Between),
            Self::Cleaning => Some(Moving::Gone),
            Self::Preparing | Self::Undoing | Self::Failed => None,
        }
    }
}
/// The work of the old object for one drive.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Order {
    drive: String,
    to: usize,
    /// The moves began in this order.
    #[serde(default)]
    turn: u64,
    stage: Stage,
    /// The drive is the last one.
    documents: Vec<DocumentKey>,
    /// So many of them are done in this stage.
    done: usize,
    places: Vec<DrivePlace>,
    error: Option<String>,
    /// What the other object still lacks, once somebody looked.
    #[serde(skip)]
    files: Option<Vec<FilePlace>>,
    /// What the search for files read, so that it is short while the drive
    /// takes no writes. After a restart it reads everything again.
    #[serde(skip)]
    named: Arc<tokio::sync::Mutex<Named>>,
    #[serde(skip)]
    tries: Tries,
}
/// The tries in a row that failed.
#[derive(Clone, Copy, Debug, Default)]
struct Tries {
    count: u32,
    /// When the first one began.
    since: Option<Instant>,
    /// When the next one is.
    next: Option<Instant>,
}
/// A try for this drive failed and took this long. If the other object hangs
/// and has to forget several drives, they share its tries, because the other
/// moves wait during each of them. With several such objects, each waits until
/// all of them had one try, and then as long again.
fn hold_back(orders: &mut BTreeMap<String, Order>, drive: &str, took: Duration, now: Instant) {
    let Some(order) = orders.get_mut(drive) else {
        return;
    };
    order.tries.count += 1;
    let pause = Duration::from_millis(100 << order.tries.count.min(9));
    order.tries.next = Some(now + pause);
    if order.stage != Stage::Undoing {
        return;
    }
    let object = order.to;
    let undone = |order: &&mut Order| order.stage == Stage::Undoing;
    let failing = orders.values_mut().filter(undone);
    let failing = failing.filter(|order| order.tries.count > 0);
    let objects: BTreeSet<_> = failing.map(|order| order.to).collect();
    let next = now + took * objects.len() as u32;
    for order in orders.values_mut().filter(undone) {
        if order.to == object {
            order.tries.next = order.tries.next.max(Some(next));
        }
    }
}
/// The order that has its turn now, or whose next try comes first.
fn next_of(orders: &BTreeMap<String, Order>, now: Instant) -> Option<&Order> {
    let undone = |order: &&Order| order.stage == Stage::Undoing;
    // One after the other, so that few drives wait at a time. A later one can
    // have a document that left an earlier one.
    let place = |order: &&Order| match order.stage {
        Stage::Copying | Stage::Switching => 0,
        Stage::Cleaning => 1,
        _ => 2,
    };
    let moves = orders.values();
    let moves = moves.filter(|order| order.stage != Stage::Failed && !undone(order));
    let first = moves.min_by_key(|order| (place(order), order.turn));
    // Nobody can write into a drive that is copied, so nothing passes it.
    if first.as_ref().is_some_and(|order| place(order) == 0) {
        return first;
    }
    // A drive that stays is in use again, so the others pass it while it waits.
    // They can need the documents that the other object still has to forget.
    let all = first.into_iter().chain(orders.values().filter(undone));
    all.min_by_key(|order| {
        let pause = order.tries.next.filter(|next| *next > now);
        (pause, !undone(order), order.tries.count)
    })
}
/// What the new object knows about a drive on its way.
#[derive(Clone, Debug, Serialize, Deserialize)]
struct Coming {
    from: usize,
    documents: Vec<DocumentKey>,
    /// The end of the log before the first operation of the drive.
    first: Option<u64>,
    places: Vec<DrivePlace>,
}

/// What the objects ask each other. Only an object can ask, see
/// [`ph_api::Peers`]. All steps can be repeated.
#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", tag = "step")]
pub(crate) enum Step {
    /// How far is this drive, and is it here?
    State {
        drive: String,
    },
    /// An administrator wants the drive in another object.
    Start {
        drive: String,
        to: usize,
    },
    Cancel {
        drive: String,
    },

    /// These documents will come, or these instead of the earlier ones.
    Announce {
        drive: String,
        from: usize,
        documents: Vec<DocumentKey>,
    },
    Lacks {
        hashes: BTreeSet<String>,
    },
    File {
        from: usize,
        file: Box<FilePlace>,
    },
    /// The operations come now.
    Begin {
        drive: String,
        places: Vec<DrivePlace>,
    },
    Parts {
        drive: String,
        parts: Vec<Part>,
    },
    Permissions {
        drive: String,
        rows: BTreeMap<String, Value>,
    },
    /// The marks of erased documents of the drive.
    Erased {
        drive: String,
        markers: Vec<Operation>,
        /// The documents of these marks that not everybody could read.
        #[serde(default)]
        hidden: BTreeSet<String>,
    },
    /// Everything is there, and no other object shows the drive.
    Show {
        drive: String,
    },
    Drop {
        drive: String,
    },
}
#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
enum Answer<T> {
    Done(T),
    /// It would fail again.
    Refused(String),
}
/// For an administrator.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct State {
    drive_id: String,
    /// The number of the object that has the drive, beginning with 1.
    object: usize,
    to_object: Option<usize>,
    state: String,
    documents: usize,
    copied: usize,
    error: Option<String>,
}

/// Whether the same step can work later.
fn is_passing(error: &anyhow::Error) -> bool {
    let conflict = error.downcast_ref::<StoreError>();
    is_outage(error)
        || conflict.is_some_and(StoreError::is_conflict)
        || [
            Fault::REACTOR_BUSY,
            Fault::SERVER_BUSY,
            Fault::TRUST_UNAVAILABLE,
            Fault::DRIVE_MOVING,
        ]
        .iter()
        .any(|fault| fault.caused(error))
}
fn refused(reason: impl Into<String>) -> anyhow::Error {
    Fault::BAD_USER_INPUT.because(reason.into()).into()
}
fn ids(documents: &[DocumentKey]) -> BTreeSet<String> {
    documents
        .iter()
        .map(|key| key.document_id.clone())
        .collect()
}
async fn wait(what: &str, end: Instant) -> Result<()> {
    ensure!(
        Instant::now() < end,
        Fault::SERVER_BUSY.because(format!("The drive waits for {what}."))
    );
    sleep(LOOK).await;
    Ok(())
}
/// What takes no writes besides the documents.
fn doors(drive: &str) -> BTreeSet<String> {
    [ph_sync::door(drive), UPLOADS.to_owned()].into()
}

#[derive(Clone)]
pub(crate) struct Moves(Arc<Inner>);
struct Inner {
    host: Host,
    objects: Objects,
    files: Option<Service>,
    runners: Vec<Runner>,
    packages: Packages,
    /// The drives that the settings make at each start.
    settled: BTreeSet<String>,
    orders: Mutex<BTreeMap<String, Order>>,
    /// Held during each step for a drive that comes.
    coming: tokio::sync::Mutex<BTreeMap<String, Coming>>,
    news: tokio::sync::Notify,
    starts: tokio::sync::Mutex<()>,
    /// The drives that an administrator wants to keep here.
    cancelled: Mutex<BTreeSet<String>>,
}

impl Moves {
    /// Go on after the end of this object. Until this returns, nobody may ask
    /// it anything.
    pub async fn open(
        host: &Host,
        objects: Objects,
        files: Option<Service>,
        runners: Vec<Runner>,
        packages: Packages,
        settled: BTreeSet<String>,
    ) -> Result<Self> {
        let store = host.reactor.store();
        let (mut orders, mut coming) = (BTreeMap::new(), BTreeMap::new());
        for row in store.scan(LEAVING, "", None, 1024).await? {
            let order: Order = serde_json::from_value(row.value)?;
            orders.insert(row.key, order);
        }
        for row in store.scan(ARRIVING, "", None, 1024).await? {
            let drive: Coming = serde_json::from_value(row.value)?;
            host.set_moving(&ids(&drive.documents), Some(Moving::Between));
            coming.insert(row.key, drive);
        }
        let moves = Self(Arc::new(Inner {
            host: host.clone(),
            objects,
            files,
            runners,
            packages,
            settled,
            orders: Mutex::new(orders.clone()),
            coming: tokio::sync::Mutex::new(coming),
            news: Default::default(),
            starts: Default::default(),
            cancelled: Default::default(),
        }));
        for order in orders.values() {
            if let Some(moving) = order.stage.moving() {
                let ids = ids(&order.documents);
                host.set_moving(&ids, Some(moving));
                let shut = match order.stage {
                    Stage::Cleaning => ids,
                    _ => &ids | &doors(&order.drive),
                };
                host.reactor.close_documents(&shut).await;
            }
        }
        Ok(moves)
    }
    fn orders(&self) -> MutexGuard<'_, BTreeMap<String, Order>> {
        let orders = self.0.orders.lock();
        orders.unwrap_or_else(PoisonError::into_inner)
    }
    fn cancelled(&self) -> MutexGuard<'_, BTreeSet<String>> {
        let cancelled = self.0.cancelled.lock();
        cancelled.unwrap_or_else(PoisonError::into_inner)
    }
    /// Look between two steps.
    fn is_wanted(&self, drive: &str) -> Result<()> {
        ensure!(
            !self.cancelled().contains(drive),
            refused("An administrator cancelled the move.")
        );
        Ok(())
    }
    fn order(&self, drive: &str) -> Option<Order> {
        self.orders().get(drive).cloned()
    }
    fn runners(&self) -> Vec<Runner> {
        let own = self.0.runners.iter().cloned();
        own.chain(self.0.packages.runners()).collect()
    }
    /// The new state counts when it is in the store.
    async fn save(&self, order: &Order) -> Result<()> {
        let mut batch = Commit::default();
        batch.put(LEAVING, &order.drive, json!(order));
        self.0.host.reactor.store().commit(batch).await?;
        self.orders().insert(order.drive.clone(), order.clone());
        Ok(())
    }
    async fn remove(&self, namespace: &str, drive: &str) -> Result<()> {
        let mut batch = Commit::default();
        batch.delete(namespace, drive);
        self.0.host.reactor.store().commit(batch).await?;
        Ok(())
    }

    async fn tell<T: DeserializeOwned>(
        &self,
        object: usize,
        step: Step,
        patience: Duration,
    ) -> Result<T> {
        let answer = if object == self.0.objects.own {
            Box::pin(ph_rt::sendable(self.answer(step))).await?
        } else {
            let question = about_move(step)?;
            let host = &self.0.host;
            host.ask_object(object, question, patience).await?
        };
        match serde_json::from_str(&answer)? {
            Answer::Done(answer) => Ok(answer),
            Answer::Refused(reason) => Err(refused(reason)),
        }
    }
    /// The answer to a step, for [`crate::Embedded::answer_object`].
    pub async fn answer(&self, step: Step) -> Result<String> {
        let answer = match self.take(step).await {
            Ok(answer) => Answer::Done(answer),
            Err(error) if is_passing(&error) => return Err(error),
            Err(error) => Answer::Refused(ph_wire::reason(&error).to_string()),
        };
        Ok(serde_json::to_string(&answer)?)
    }
    async fn take(&self, step: Step) -> Result<Value> {
        let host = &self.0.host;
        match step {
            Step::State { drive } => return Ok(json!(self.state(&drive).await?)),
            Step::Start { drive, to } => return Ok(json!(self.start(&drive, to).await?)),
            Step::Cancel { drive } => self.cancel(&drive).await?,
            Step::Lacks { hashes } => {
                let files = self.0.files.as_ref();
                let files = files.with_context(|| refused("That object has no attachments."))?;
                return Ok(json!(files.lacks(hashes).await?));
            }
            Step::File { from, file } => {
                let files = self.0.files.as_ref().context("no attachments")?;
                let folder = self.0.objects.files.as_ref().context("no attachments")?;
                files.take_file(&file, folder(from).as_ref()).await?;
            }
            Step::Announce {
                drive,
                from,
                documents,
            } => self.announce(drive, from, documents).await?,
            Step::Begin { drive, places } => {
                let mut coming = self.0.coming.lock().await;
                let known = coming.get_mut(&drive).context("unknown move")?;
                if known.first.is_none() {
                    known.first = Some(host.reactor.store().head().await?);
                }
                known.places = places;
                self.note(&drive, known).await?;
                self.place_processors(known, Arrival::Waits).await?;
            }
            Step::Parts { drive, parts } => {
                let coming = self.0.coming.lock().await;
                let known = coming.get(&drive).context("unknown move")?;
                let mut taken = vec![];
                for part in parts {
                    ensure!(known.documents.contains(&part.key), "unknown document");
                    taken.push(host.reactor.take_part(part).await?);
                }
                return Ok(json!(taken));
            }
            Step::Permissions { drive, rows } => {
                let coming = self.0.coming.lock().await;
                let ids = ids(&coming.get(&drive).context("unknown move")?.documents);
                ensure!(rows.keys().all(|id| ids.contains(id)), "unknown document");
                let rows = rows.into_iter().map(|(id, row)| (id, Some(row)));
                host.set_moved_permissions(rows.collect()).await?;
            }
            Step::Erased {
                drive,
                markers,
                hidden,
            } => {
                let coming = self.0.coming.lock().await;
                ensure!(coming.contains_key(&drive), "unknown move");
                for marker in markers {
                    let id = marker.action.input["documentId"].as_str();
                    let id = id.context("invalid mark")?.to_owned();
                    let drives = [drive.clone()].into();
                    let hidden = hidden.contains(&id);
                    let marked = host.reactor.import_marker(&id, &marker, drives, hidden);
                    marked.await?;
                }
            }
            Step::Show { drive } => self.show(&drive).await?,
            Step::Drop { drive } => {
                let mut coming = self.0.coming.lock().await;
                if let Some(known) = coming.get(&drive) {
                    let mut done = 0;
                    while !self.forget(&drive, &known.documents, &mut done).await? {}
                    self.remove(ARRIVING, &drive).await?;
                    host.set_moving(&ids(&known.documents), None);
                    coming.remove(&drive);
                }
            }
        }
        Ok(Value::Null)
    }

    async fn note(&self, drive: &str, coming: &Coming) -> Result<()> {
        let mut batch = Commit::default();
        batch.put(ARRIVING, drive, json!(coming));
        self.0.host.reactor.store().commit(batch).await?;
        Ok(())
    }
    async fn announce(
        &self,
        drive: String,
        from: usize,
        documents: Vec<DocumentKey>,
    ) -> Result<()> {
        let host = &self.0.host;
        let mut coming = self.0.coming.lock().await;
        let known = coming.get(&drive).map(|known| known.documents.clone());
        let known = known.unwrap_or_default();
        let (before, after) = (ids(&known), ids(&documents));
        let new = |key: &DocumentKey| {
            after.contains(&key.document_id) && !before.contains(&key.document_id)
        };
        let busy = |other: &str| {
            Fault::SERVER_BUSY.because(format!(
                "Object {} still has documents of the drive {other}, which moved before. That move has to end first.",
                self.0.objects.own + 1
            ))
        };
        // Another drive that does not come any more can still have one of them
        // here, and its end removes all of its documents.
        for (other, known) in coming.iter().filter(|(id, _)| **id != drive) {
            ensure!(!known.documents.iter().any(new), busy(other));
        }
        // So does the end of a drive that left.
        let left = |order: &&Order| {
            matches!(order.stage, Stage::Switching | Stage::Cleaning)
                && order.documents.iter().any(new)
        };
        let left = self.orders().values().find(left).map(|o| o.drive.clone());
        ensure!(left.is_none(), busy(&left.unwrap_or_default()));
        for id in after.difference(&before) {
            ensure!(
                !host.reactor.is_document_id_taken(id).await?,
                refused(format!(
                    "Object {} already knows the document {id}.",
                    self.0.objects.own + 1
                ))
            );
        }
        // A document left the drive before it takes no more writes.
        for id in before.difference(&after) {
            host.reactor.forget_document(id, &known).await?;
        }
        let first = coming.get(&drive).and_then(|known| known.first);
        let new = Coming {
            from,
            documents,
            first,
            places: vec![],
        };
        self.note(&drive, &new).await?;
        host.set_moving(&(&before - &after), None);
        host.set_moving(&after, Some(Moving::Between));
        coming.insert(drive, new);
        Ok(())
    }
    async fn place_processors(&self, coming: &Coming, arrival: Arrival) -> Result<()> {
        let runners = self.runners();
        for place in &coming.places {
            let runner = runners.iter().find(|runner| runner.name() == place.factory);
            // Its package is gone since the drive began to come, and nothing
            // may stop the drive now.
            if runner.is_none() && matches!(arrival, Arrival::Complete { .. }) {
                tracing::warn!(
                    processor = place.factory,
                    "a drive came without a processor"
                );
                continue;
            }
            let runner = runner.with_context(|| {
                refused(format!("The other object does not run the processor {}. Wait until it has the same packages.", place.factory))
            })?;
            runner.take_drive(place, arrival).await?;
        }
        Ok(())
    }
    async fn show(&self, drive: &str) -> Result<()> {
        let host = &self.0.host;
        let mut coming = self.0.coming.lock().await;
        let Some(known) = coming.get(drive) else {
            // The first answer got lost.
            let here = host.reactor.is_document_id_taken(drive).await?;
            ensure!(here, "unknown move");
            return Ok(());
        };
        let arrival = Arrival::Complete {
            from: known.first.context("the drive did not begin to come")?,
            through: host.reactor.store().head().await?,
        };
        self.place_processors(known, arrival).await?;
        self.remove(ARRIVING, drive).await?;
        host.set_moving(&ids(&known.documents), None);
        coming.remove(drive);
        Ok(())
    }
    /// Remove some documents of a drive that nobody sees here, after the first
    /// `done` ones. False if some are left. Every part can be repeated.
    async fn forget(&self, drive: &str, keys: &[DocumentKey], done: &mut usize) -> Result<bool> {
        let host = &self.0.host;
        if *done == 0 {
            for runner in self.runners() {
                runner.forget_drive(drive).await?;
            }
            host.sync.forget_drive(drive).await?;
        }
        let ids: Vec<_> = ids(keys).into_iter().collect();
        for id in ids.iter().skip(*done).take(STEP) {
            host.reactor.forget_document(id, keys).await?;
            *done += 1;
        }
        if *done < ids.len() {
            return Ok(false);
        }
        host.reactor.purge_later();
        let rows = ids.into_iter().map(|id| (id, None)).collect();
        host.set_moved_permissions(rows).await?;
        Ok(true)
    }

    async fn state(&self, drive: &str) -> Result<Option<State>> {
        let object = self.0.objects.own + 1;
        let key = DocumentKey::main(drive);
        let drive = &self.0.host.reactor.resolve(&key).await?.document_id;
        if let Some(order) = self.order(drive) {
            let copied = match order.stage {
                Stage::Preparing | Stage::Undoing | Stage::Failed => 0,
                Stage::Copying => order.done,
                Stage::Switching | Stage::Cleaning => order.documents.len(),
            };
            return Ok(Some(State {
                drive_id: order.drive,
                object: match order.stage {
                    Stage::Cleaning => order.to + 1,
                    _ => object,
                },
                to_object: Some(order.to + 1),
                state: json!(order.stage).as_str().unwrap_or_default().into(),
                documents: order.documents.len(),
                copied,
                error: order.error,
            }));
        }
        let comes = self.0.coming.lock().await.contains_key(drive);
        Ok(
            (!comes && self.0.host.holds_drive(drive).await?).then(|| State {
                drive_id: drive.clone(),
                object,
                to_object: None,
                state: "RESTS".into(),
                documents: 0,
                copied: 0,
                error: None,
            }),
        )
    }
    async fn start(&self, drive: &str, to: usize) -> Result<State> {
        let _one = self.0.starts.lock().await;
        let state = self.state(drive).await?;
        let state = state.with_context(|| refused("This object does not have the drive."))?;
        let drive = state.drive_id.clone();
        let order = self.order(&drive);
        let runs = order
            .as_ref()
            .is_some_and(|order| order.stage != Stage::Failed);
        if to == self.0.objects.own || runs {
            ensure!(
                runs || state.object == to + 1,
                refused("The drive is in this object already.")
            );
            ensure!(
                order.is_none_or(|order| order.to == to),
                refused(
                    "The drive is on its way to another object. Wait for the end of this move, or cancel it."
                )
            );
            return Ok(state);
        }
        let documents = self.list(&drive).await?;
        for runner in self.runners() {
            // It tells about a processor that failed.
            runner.place_of_drive(&drive, 0).await?;
        }
        let last = self.orders().values().map(|order| order.turn).max();
        self.save(&Order {
            drive: drive.clone(),
            to,
            turn: last.unwrap_or_default() + 1,
            stage: Stage::Preparing,
            documents,
            done: 0,
            places: vec![],
            error: None,
            files: None,
            named: Default::default(),
            tries: Default::default(),
        })
        .await?;
        self.cancelled().remove(&drive);
        self.0.news.notify_one();
        self.state(&drive).await?.context("the order is gone")
    }
    async fn cancel(&self, drive: &str) -> Result<()> {
        let stage = {
            // The move looks for this under the same lock before it switches.
            let mut orders = self.orders();
            let Some(order) = orders.get_mut(drive) else {
                return Ok(());
            };
            if matches!(order.stage, Stage::Preparing | Stage::Copying) {
                self.cancelled().insert(drive.to_owned());
                order.tries.next = None;
            }
            order.stage
        };
        match stage {
            Stage::Failed => {
                // The drive can begin to move again at the same moment. Then
                // this command came first.
                let _one = self.0.starts.lock().await;
                let order = self.order(drive);
                if order.is_some_and(|order| order.stage == Stage::Failed) {
                    self.remove(LEAVING, drive).await?;
                    self.orders().remove(drive);
                }
            }
            Stage::Undoing => {}
            Stage::Preparing | Stage::Copying => self.0.news.notify_one(),
            Stage::Switching | Stage::Cleaning => {
                return Err(refused(
                    "The other object has the whole drive already, so the move ends in a moment.",
                ));
            }
        }
        Ok(())
    }
    /// Everything that has to go with the drive. This fails if something would
    /// get lost.
    async fn list(&self, drive: &str) -> Result<Vec<DocumentKey>> {
        let host = &self.0.host;
        ensure!(
            !self.0.settled.contains(drive),
            refused(
                "The settings of the server name this drive, and the first object makes it at each start. Remove it from node.drives first."
            )
        );
        let peers = host.sync.peers_of_drive(drive).await?;
        let documents = host.reactor.documents_of_drive(drive, &peers.created);
        let mut documents = documents.await?;
        // What was in this drive before can still be on its way here with
        // another one.
        for known in self.0.coming.lock().await.values() {
            let coming = ids(&known.documents);
            documents.retain(|key| !coming.contains(&key.document_id));
        }
        for key in &documents {
            let kind = host.reactor.stored_type(key).await?;
            let runs = ["powerhouse/workflow", "powerhouse/connection"];
            ensure!(
                !kind.is_some_and(|kind| runs.contains(&&*kind)),
                refused(format!(
                    "The document {} belongs to a workflow. Its runs, its times and its secrets cannot move. Take it out of the drive first.",
                    key.document_id
                ))
            );
        }
        ensure!(
            json!(documents).to_string().len() < LIST,
            refused("The drive has too many documents for a move.")
        );
        if !self.0.objects.is_home() {
            return Ok(documents);
        }
        // First, because a package can start during the next question.
        if let Some((package, starts)) = self.0.packages.unknown_tables() {
            let package = format!("The package {package} can have tables about this drive");
            if starts {
                let reason = format!("{package}, and it has not started yet. Try again later.");
                return Err(Fault::SERVER_BUSY.because(reason).into());
            }
            return Err(refused(format!(
                "{package}, but it does not run now. Move the drive when it runs again, or uninstall the package first."
            )));
        }
        if let Some(package) = self.0.packages.tables_of_drive(drive).await? {
            return Err(refused(format!(
                "The package {package} keeps tables about this drive, and only the first object has tables. The drive has to stay there."
            )));
        }
        Ok(documents)
    }

    /// Do some work for a drive.
    async fn advance(&self, order: &mut Order) -> Result<()> {
        let (to, drive) = (order.to, order.drive.clone());
        match order.stage {
            Stage::Preparing => {
                self.is_wanted(&drive)?;
                if order.files.is_none() {
                    // It waited for the moves before, and changed meanwhile.
                    order.documents = self.list(&drive).await?;
                    self.announce_to(order).await?;
                }
                // Look until nothing is left, so that few come after the fence.
                let mut files = order.files.take().unwrap_or_default();
                if files.is_empty() {
                    files = self.missing_files(order).await?;
                }
                if let Some(file) = files.pop() {
                    self.send_file(to, file).await?;
                    order.files = Some(files);
                    self.orders().insert(drive, order.clone());
                    return Ok(());
                }
                self.fence(order).await?;
            }
            Stage::Copying => {
                self.is_wanted(&drive)?;
                if order.done == 0 {
                    self.announce_to(order).await?;
                    let places = order.places.clone();
                    let begin = Step::Begin { drive, places };
                    self.tell::<Value>(to, begin, PATIENCE).await?;
                }
                if order.done < order.documents.len() {
                    self.send_documents(order).await?;
                    self.orders().insert(order.drive.clone(), order.clone());
                    return Ok(());
                }
                self.send_rest(order).await?;
                self.switch(order).await?;
            }
            Stage::Switching => {
                self.tell::<Value>(to, Step::Show { drive }, PATIENCE)
                    .await?;
                let ids = ids(&order.documents);
                self.0.host.free_names(&ids).await?;
                order.stage = Stage::Cleaning;
                order.done = 0;
                self.save(order).await?;
                self.0.host.set_moving(&ids, Some(Moving::Gone));
                tracing::info!(drive = order.drive, "the drive is in object {} now", to + 1);
            }
            Stage::Cleaning => {
                let (host, ids) = (&self.0.host, ids(&order.documents));
                if order.done == 0 {
                    if let Some(files) = &self.0.files {
                        files.forget_uploads(&ids).await?;
                    }
                    host.reactor.open_documents(&doors(&drive));
                }
                let forgotten = self.forget(&drive, &order.documents, &mut order.done);
                if !forgotten.await? {
                    self.orders().insert(drive, order.clone());
                    return Ok(());
                }
                self.remove(LEAVING, &drive).await?;
                host.set_moving(&ids, None);
                host.reactor.open_documents(&ids);
                // From here on, the documents can come back.
                self.orders().remove(&drive);
            }
            Stage::Undoing => {
                self.tell::<Value>(to, Step::Drop { drive }, PATIENCE)
                    .await?;
                order.stage = Stage::Failed;
                self.save(order).await?;
            }
            Stage::Failed => {}
        }
        Ok(())
    }
    async fn announce_to(&self, order: &Order) -> Result<()> {
        self.look_for_undone(order)?;
        let step = Step::Announce {
            drive: order.drive.clone(),
            from: self.0.objects.own,
            documents: order.documents.clone(),
        };
        self.tell(order.to, step, PATIENCE).await
    }
    /// A drive that stayed can have had one of the documents, and the other
    /// object still has to forget it.
    fn look_for_undone(&self, order: &Order) -> Result<()> {
        let documents = ids(&order.documents);
        for other in self.orders().values_mut() {
            let mut keys = other.documents.iter();
            if other.stage == Stage::Undoing
                && other.to == order.to
                && keys.any(|key| documents.contains(&key.document_id))
            {
                // It has its turn before the next try of this one.
                other.tries.next = None;
                let reason = format!("The move of the drive {} has to end first.", other.drive);
                return Err(Fault::SERVER_BUSY.because(reason).into());
            }
        }
        Ok(())
    }
    async fn missing_files(&self, order: &Order) -> Result<Vec<FilePlace>> {
        let Some(files) = &self.0.files else {
            return Ok(vec![]);
        };
        let mut named = order.named.lock().await;
        let mut found = files.files_of(&order.documents, &mut named).await?;
        drop(named);
        if found.is_empty() {
            return Ok(found);
        }
        let hashes = found.iter().map(|file| file.hash().to_owned()).collect();
        let lacking = self.tell(order.to, Step::Lacks { hashes }, PATIENCE);
        let lacking: BTreeSet<String> = lacking.await?;
        found.retain(|file| lacking.contains(file.hash()));
        Ok(found)
    }
    async fn send_file(&self, to: usize, file: FilePlace) -> Result<()> {
        let from = self.0.objects.own;
        let file = Box::new(file);
        self.tell(to, Step::File { from, file }, LONG).await
    }
    /// The drive takes no writes from here on.
    async fn fence(&self, order: &mut Order) -> Result<()> {
        order.documents = self.list(&order.drive).await?;
        let mut closed = ids(&order.documents);
        match self.close(order, &mut closed).await {
            Ok(()) => {
                order.stage = Stage::Copying;
                order.done = 0;
                order.error = None;
                // The store can have this also after an error, so the drive
                // stays closed until the next try or the end of the move.
                self.orders().insert(order.drive.clone(), order.clone());
                self.save(order).await
            }
            Err(error) => {
                self.open_again(&order.drive, &closed);
                Err(error)
            }
        }
    }
    fn open_again(&self, drive: &str, ids: &BTreeSet<String>) {
        self.0.host.reactor.open_documents(&(ids | &doors(drive)));
        self.0.host.set_moving(ids, None);
    }
    async fn close(&self, order: &mut Order, closed: &mut BTreeSet<String>) -> Result<()> {
        let Inner { host, .. } = &*self.0;
        let (reactor, drive) = (&host.reactor, &order.drive);
        let end = Instant::now() + FENCE;
        host.set_moving(closed, Some(Moving::Leaving));
        ensure!(
            host.drain_requests(FENCE).await?,
            Fault::SERVER_BUSY.because("The drive waits for a request that began earlier.")
        );
        let doors = doors(drive);
        reactor.close_documents(&doors).await;
        loop {
            while host.sync.peers_of_drive(drive).await?.busy {
                // Its error can be about another drive.
                if let Err(error) = host.sync.apply_step().await {
                    tracing::debug!("a step of the sync failed: {error:#}");
                }
                wait("operations of a sync peer", end).await?;
            }
            // They can write into the drive for what they get, and that again
            // for this.
            for _ in 0..3 {
                self.places(drive, end).await?;
            }
            reactor.close_documents(closed).await;
            while reactor.has_jobs(closed).await? || !host.have_owners(closed) {
                wait("writes that are not done", end).await?;
            }
            // The last writes can have brought documents.
            let documents = self.list(drive).await?;
            let all = ids(&documents);
            let same = all.is_subset(closed);
            closed.extend(all);
            order.documents = documents;
            if same {
                break;
            }
            host.set_moving(closed, Some(Moving::Leaving));
        }
        // These left the drive just before.
        let gone = &*closed - &ids(&order.documents);
        reactor.open_documents(&gone);
        host.set_moving(&gone, None);
        // If the other object cannot take one of them yet, the drive takes
        // writes again until the next try.
        self.announce_to(order).await?;
        order.places = self.places(drive, end).await?;
        Ok(())
    }
    /// The places of its processors, when they have everything until now.
    async fn places(&self, drive: &str, end: Instant) -> Result<Vec<DrivePlace>> {
        let through = self.0.host.reactor.store().head().await?;
        let mut places = vec![];
        for runner in self.runners() {
            let place = loop {
                match runner.place_of_drive(drive, through).await? {
                    Some(place) => break place,
                    None => drop(runner.step().await?),
                }
                wait("a processor", end).await?;
            };
            places.extend(place);
        }
        Ok(places)
    }
    /// Send some documents with their operations.
    async fn send_documents(&self, order: &mut Order) -> Result<()> {
        let reactor = &self.0.host.reactor;
        let (mut parts, mut bytes) = (vec![], 0);
        for key in order.documents[order.done..].iter().take(STEP) {
            let part = reactor.part_of(key, &mut Default::default()).await?;
            bytes += part.bytes()?;
            let whole = part.is_last();
            // The others come first, so that each step has progress.
            if bytes > STEP_BYTES && !parts.is_empty() {
                break;
            }
            parts.push(part);
            if !whole {
                break;
            }
        }
        for taken in self.send(order, parts).await? {
            if let Taken::Some(operations) = taken {
                let key = order.documents[order.done].clone();
                self.send_long(order, &key, operations).await?;
            }
            order.done += 1;
        }
        Ok(())
    }
    async fn send(&self, order: &Order, parts: Vec<Part>) -> Result<Vec<Taken>> {
        let drive = order.drive.clone();
        self.tell(order.to, Step::Parts { drive, parts }, PATIENCE)
            .await
    }
    /// The rest of a document of which the other object has some operations.
    async fn send_long(&self, order: &Order, key: &DocumentKey, operations: usize) -> Result<()> {
        let reactor = &self.0.host.reactor;
        let mut sent = reactor.sent(key, operations).await?;
        for _ in 0..TRIES {
            loop {
                let part = reactor.part_of(key, &mut sent).await?;
                match self.send(order, vec![part]).await?.pop() {
                    Some(Taken::All) => return Ok(()),
                    Some(Taken::Some(n)) if n == sent.operations => {}
                    Some(Taken::Some(n)) => {
                        sent = reactor.sent(key, n).await?;
                        break;
                    }
                    None => anyhow::bail!("the other object gave no answer"),
                }
            }
        }
        anyhow::bail!(
            "the other object has other operations of {}",
            key.document_id
        )
    }
    async fn send_rest(&self, order: &Order) -> Result<()> {
        // An edit can name a file that came after the first look.
        for file in self.missing_files(order).await? {
            self.send_file(order.to, file).await?;
        }
        let (host, drive) = (&self.0.host, &order.drive);
        let rows = host.permissions_to_move(&ids(&order.documents)).await?;
        let mut rows = rows.into_iter().peekable();
        while rows.peek().is_some() {
            let step = Step::Permissions {
                drive: drive.clone(),
                rows: rows.by_ref().take(STEP).collect(),
            };
            self.tell::<Value>(order.to, step, PATIENCE).await?;
        }
        let erased = host.reactor.markers().await?.into_iter();
        let mut erased = erased
            .filter(|mark| mark.collections.contains(drive))
            .peekable();
        while erased.peek().is_some() {
            let some: Vec<_> = erased.by_ref().take(STEP).collect();
            let hidden = some.iter().filter(|mark| mark.hidden);
            let step = Step::Erased {
                drive: drive.clone(),
                hidden: hidden.map(|mark| mark.document_id().into()).collect(),
                markers: some.into_iter().map(|mark| mark.marker).collect(),
            };
            self.tell::<Value>(order.to, step, PATIENCE).await?;
        }
        Ok(())
    }
    /// Nobody sees the drive here from now on.
    async fn switch(&self, order: &mut Order) -> Result<()> {
        let (host, ids) = (&self.0.host, ids(&order.documents));
        host.set_moving(&ids, Some(Moving::Closing));
        let switched = async {
            // Until then a read could miss what it began to read.
            ensure!(
                host.drain_requests(FENCE).await?,
                Fault::SERVER_BUSY.because("The drive waits for a request that began earlier.")
            );
            order.stage = Stage::Switching;
            {
                // From here on, nobody can cancel it.
                let mut orders = self.orders();
                self.is_wanted(&order.drive)?;
                orders.insert(order.drive.clone(), order.clone());
            }
            host.set_moving(&ids, Some(Moving::Between));
            self.save(order).await
        };
        let switched = switched.await;
        if switched.is_err() {
            order.stage = Stage::Copying;
            self.orders().insert(order.drive.clone(), order.clone());
            host.set_moving(&ids, Some(Moving::Leaving));
        }
        switched
    }
    /// The drive stays, and takes writes again.
    async fn undo(&self, order: &mut Order) -> Result<()> {
        let fenced = order.stage == Stage::Copying;
        order.stage = Stage::Undoing;
        order.named = Default::default();
        let waits = |other: &&Order| other.stage == Stage::Undoing && other.to == order.to;
        // The object that has to forget it can be one that hangs.
        let next = {
            let orders = self.orders();
            let others = orders.values().filter(waits);
            others.map(|other| other.tries.next).max()
        };
        order.tries.next = next.flatten();
        self.save(order).await?;
        if fenced {
            self.open_again(&order.drive, &ids(&order.documents));
        }
        self.0.news.notify_one();
        Ok(())
    }
    fn next_order(&self) -> Option<Order> {
        next_of(&self.orders(), Instant::now()).cloned()
    }
    async fn work(&self, mut order: Order) -> Result<()> {
        let drive = order.drive.clone();
        let began = Instant::now();
        let error = match self.advance(&mut order).await {
            Ok(()) => {
                if let Some(order) = self.orders().get_mut(&drive) {
                    order.tries = Tries::default();
                }
                return Ok(());
            }
            Err(error) => error,
        };
        let reason = ph_wire::reason(&error).to_string();
        tracing::warn!(drive, "the move of a drive waits: {reason}");
        // An administrator can have cancelled it meanwhile.
        let Some(mut order) = self.order(&drive) else {
            return Ok(());
        };
        let tries = order.tries.count + 1;
        // The clients wait only for a copy that goes on.
        let late = order.tries.since.get_or_insert(began).elapsed() >= FENCE;
        let late = late && order.stage == Stage::Copying;
        let passes = is_passing(&error) || !Fault::BAD_USER_INPUT.caused(&error);
        order.error = Some(reason);
        if matches!(order.stage, Stage::Preparing | Stage::Copying)
            && (!passes || late || tries >= TRIES)
        {
            order.tries = Tries::default();
            return self.undo(&mut order).await;
        }
        let mut orders = self.orders();
        orders.insert(drive.clone(), order);
        hold_back(&mut orders, &drive, began.elapsed(), Instant::now());
        Ok(())
    }
}

#[ph_rt::async_trait]
impl Duty for Moves {
    fn name(&self) -> &str {
        "powerhouse/objects/moves"
    }
    fn place(&self) -> Place {
        Place::Process
    }
    async fn woken(&self) {
        self.0.news.notified().await;
    }
    async fn pass(&self, budget: &Budget) -> Result<Next> {
        loop {
            let Some(order) = self.next_order() else {
                return Ok(Next::Change(None));
            };
            Box::pin(self.work(order)).await?;
            budget.item();
            let next = self.next_order().and_then(|order| order.tries.next);
            let pause = next.map(|next| next.saturating_duration_since(Instant::now()));
            if let Some(pause) = pause.filter(|pause| !pause.is_zero()) {
                return Ok(Next::after(pause));
            }
            if budget.spent() {
                return Ok(Next::Now);
            }
        }
    }
}

/// The commands of an administrator. They come to the first object, which asks
/// the others.
#[ph_api::async_trait]
impl Subgraph for Moves {
    fn name(&self) -> &str {
        "objects"
    }
    fn sdl(&self) -> &str {
        ph_api::OBJECTS_SDL
    }
    async fn resolve(&self, ctx: &RequestContext, request: FieldRequest) -> Result<Value> {
        ensure!(ctx.is_operator()?, Fault::FORBIDDEN);
        ensure!(self.0.objects.is_home(), "this is not the first object");
        let args = &request.arguments;
        let drive = args["driveId"].as_str().unwrap_or_default().to_owned();
        ph_wire::validate_name(&drive)?;
        let mut states = vec![];
        for object in 0..self.0.objects.count {
            let drive = drive.clone();
            let state = self.tell::<Option<State>>(object, Step::State { drive }, PATIENCE);
            states.extend(state.await?.map(|state| (object, state)));
        }
        // The old object tells more than the new one.
        states.sort_by_key(|(_, state)| state.to_object.is_none());
        let Some((object, state)) = states.into_iter().next() else {
            ensure!(request.field == "driveMove", Fault::DOCUMENT_NOT_FOUND);
            return Ok(Value::Null);
        };
        let drive = state.drive_id.clone();
        match request.field.as_str() {
            "driveMove" => Ok(json!(state)),
            "moveDrive" => {
                let to = args["toObject"].as_u64().unwrap_or_default() as usize;
                ensure!(
                    (1..=self.0.objects.count).contains(&to),
                    refused(format!(
                        "This server has the objects 1 to {}.",
                        self.0.objects.count
                    ))
                );
                if state.to_object.is_none() && state.object == to {
                    return Ok(json!(state));
                }
                let step = Step::Start { drive, to: to - 1 };
                self.tell(object, step, LONG).await
            }
            "cancelDriveMove" => {
                self.tell::<Value>(object, Step::Cancel { drive }, PATIENCE)
                    .await?;
                Ok(json!(true))
            }
            _ => anyhow::bail!("unknown field"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn order(drive: &str, to: usize, turn: usize, stage: &str) -> (String, Order) {
        let order = serde_json::from_value(json!({
            "drive": drive, "to": to, "turn": turn, "stage": stage,
            "documents": [], "done": 0, "places": [], "error": null,
        }));
        (drive.to_owned(), order.unwrap())
    }

    /// Drives that stay wait for objects that hang for the whole time of a try.
    #[test]
    fn objects_that_hang_leave_time_for_another_move() {
        for (objects, drives) in [(1, 1), (1, 5), (2, 2), (2, 6), (4, 9)] {
            let stay = (0..drives).map(|n| order(&format!("a{n}"), n % objects, n, "UNDOING"));
            let moves = order("moves", 9, drives, "PREPARING");
            let mut orders: BTreeMap<_, _> = stay.chain([moves]).collect();
            let start = Instant::now();
            let (mut now, end) = (start, start + Duration::from_secs(3600));
            let mut tried = BTreeMap::<String, u32>::new();
            let mut moving = Duration::ZERO;
            while now < end {
                let next = next_of(&orders, now).unwrap().drive.clone();
                *tried.entry(next.clone()).or_default() += 1;
                if next == "moves" {
                    // A step of a move that has no problem.
                    let step = Duration::from_millis(100);
                    (now, moving) = (now + step, moving + step);
                } else {
                    now += PATIENCE;
                    hold_back(&mut orders, &next, PATIENCE, now);
                }
            }
            let share = moving.as_secs_f64() / (now - start).as_secs_f64();
            let fair = 1. / (objects + 1) as f64;
            assert!(share > fair * 0.8, "{objects} {drives}: {share}");
            // Each of them still gets its turn.
            assert_eq!(tried.len(), drives + 1);
            let tries = tried.iter().filter(|(id, _)| *id != "moves");
            assert!(tries.map(|(_, n)| *n).min() > Some(2), "{tried:?}");
        }
    }

    #[test]
    fn nothing_passes_a_drive_that_is_copied() {
        let now = Instant::now();
        let next = |orders: &[(&str, &str, u64)]| {
            let turns = orders.iter().enumerate();
            let orders = turns.map(|(turn, (drive, stage, wait))| {
                let (drive, mut order) = order(drive, 0, turn, stage);
                order.tries.next = Some(now + Duration::from_secs(*wait));
                (drive, order)
            });
            next_of(&orders.collect(), now).map(|order| order.drive.clone())
        };
        let is = |drive: &str| Some(drive.to_owned());
        assert_eq!(next(&[("a", "FAILED", 0)]), None);
        // A drive that stays lets the others pass, and gets its turn.
        assert_eq!(next(&[("a", "UNDOING", 9), ("b", "PREPARING", 1)]), is("b"));
        assert_eq!(next(&[("a", "UNDOING", 1), ("b", "PREPARING", 9)]), is("a"));
        // The end of its move goes first, because the others can wait for it.
        assert_eq!(next(&[("a", "PREPARING", 0), ("b", "UNDOING", 0)]), is("b"));
        // The moves keep their order, and not that of the names.
        assert_eq!(
            next(&[("b", "PREPARING", 9), ("a", "PREPARING", 1)]),
            is("b")
        );
        assert_eq!(
            next(&[("a", "PREPARING", 1), ("b", "CLEANING", 9)]),
            is("b")
        );
        for stage in ["COPYING", "SWITCHING"] {
            assert_eq!(next(&[("a", "UNDOING", 1), ("b", stage, 9)]), is("b"));
            assert_eq!(next(&[("a", "PREPARING", 1), ("b", stage, 9)]), is("b"));
        }
    }
}
