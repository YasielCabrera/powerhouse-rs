//! Stored documents whose model this host does not run. Their heads, views and
//! signed history stay readable. Everything that needs the reducer waits for
//! the model, and no other document waits with them.
use crate::{
    HEAD, HELD, INPUT, MAX_TRIES, QUEUE, Reactor,
    admission::Input,
    damage::parse,
    execution::Head,
    index::ACCESS,
    jobs::{Queue, is_own_time},
    over_limit,
    recovery::AT_START,
};
use anyhow::Result;
use ph_history::ModelUnavailable;
use ph_store::{Commit, StoreError, lookup_around};
use ph_wire::{Action, DocumentKey, millis_iso, parse_millis};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet, HashMap};

/// A model version that stored documents use and this host does not run.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReadOnlyModel {
    pub document_type: String,
    pub version: u32,
    /// Documents that were not deleted when the host last counted them.
    pub documents: usize,
}
impl std::fmt::Display for ReadOnlyModel {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.document_type)?;
        match self.version {
            0 => Ok(()),
            version => write!(f, " v{version}"),
        }
    }
}

/// How far a count of the read-only documents came.
#[derive(Default)]
pub struct ReadOnlyCount {
    after: Option<String>,
    documents: BTreeMap<(String, u32), usize>,
}

/// What the last start left waiting for a missing model.
#[derive(Default)]
pub(crate) struct Held {
    writes: usize,
    documents: BTreeSet<DocumentKey>,
}

pub(crate) fn is_unavailable(error: &anyhow::Error) -> bool {
    error.downcast_ref::<ModelUnavailable>().is_some()
}

impl Reactor {
    /// A document without its genesis upgrade has no version yet.
    fn check_model(&self, kind: &str, version: u32) -> Result<(), ModelUnavailable> {
        let registry = self.registry();
        if version == 0 {
            return match registry.latest(kind) {
                Some(_) => Ok(()),
                None => Err(ModelUnavailable(kind.into())),
            };
        }
        match registry.get(kind, version) {
            Some(_) => Ok(()),
            None => Err(ModelUnavailable(format!("{kind} v{version}"))),
        }
    }
    pub(crate) fn check_head(&self, head: &Head) -> Result<(), ModelUnavailable> {
        let document = &head.document;
        self.check_model(&document.header.document_type, document.version())
    }

    /// Models that were missing at the last count and are missing still.
    pub fn read_only_models(&self) -> Vec<ReadOnlyModel> {
        let counted = self.0.read_only.read().unwrap_or_else(|e| e.into_inner());
        counted
            .iter()
            .filter(|m| self.check_model(&m.document_type, m.version).is_err())
            .cloned()
            .collect()
    }
    /// Count the documents that are read only because their model is missing.
    /// This reads every head, so call it only when a model is known to be gone.
    pub async fn count_read_only(&self) -> Result<Vec<ReadOnlyModel>> {
        let mut count = ReadOnlyCount::default();
        loop {
            if let Some(found) = self.count_read_only_page(&mut count, 256).await? {
                return Ok(found);
            }
        }
    }
    /// The same for the next `limit` documents. There is a result, also in
    /// [`Self::read_only_models`], after the last one.
    pub async fn count_read_only_page(
        &self,
        count: &mut ReadOnlyCount,
        limit: u32,
    ) -> Result<Option<Vec<ReadOnlyModel>>> {
        self.verify_profile().await?;
        let after = count.after.as_deref();
        let page = self.scan_sound(HEAD, "", after, limit).await?;
        count.after = page.next;
        for entry in page.entries {
            let head = parse::<Head>(HEAD, &entry.key, entry.revision, entry.value);
            let head = match head {
                Err(StoreError::Damaged(damage)) => {
                    self.leave_out(&damage);
                    continue;
                }
                head => head?,
            };
            if !head.document.deleted() && self.check_head(&head).is_err() {
                let version = head.document.version();
                let slot = (head.document.header.document_type, version);
                *count.documents.entry(slot).or_default() += 1;
            }
        }
        if count.after.is_some() {
            return Ok(None);
        }
        let found: Vec<_> = std::mem::take(count)
            .documents
            .into_iter()
            .map(|((document_type, version), documents)| ReadOnlyModel {
                document_type,
                version,
                documents,
            })
            .collect();
        *self.0.read_only.write().unwrap_or_else(|e| e.into_inner()) = found.clone();
        Ok(Some(found))
    }

    /// Whether these actions on a document wait for a model that is missing.
    pub async fn needs_model(&self, key: &DocumentKey, actions: &[&Action]) -> Result<bool> {
        Ok(self.missing_model(key, actions).await?.is_some())
    }
    /// The documents of these that this host knows nothing of. Only a creation
    /// can be the next write of such a document. One whose creation still runs is
    /// known, and one with a damaged record too, so that its job reports it.
    pub async fn unknown(&self, keys: Vec<DocumentKey>) -> Result<BTreeSet<DocumentKey>> {
        let slots: Vec<_> = keys.iter().map(DocumentKey::storage_key).collect();
        let slots: Vec<_> = slots.iter().map(String::as_str).collect();
        let mut known = BTreeSet::new();
        // These records are small. A head has the state of its document.
        for slots in slots.chunks(512) {
            let (found, damaged) = lookup_around(self.store().as_ref(), ACCESS, slots).await?;
            known.extend(found.into_iter().map(|entry| entry.key));
            known.extend(damaged.into_iter().map(|damage| damage.key));
        }
        let mut unknown = BTreeSet::new();
        for key in keys {
            if known.contains(&key.storage_key()) {
                continue;
            }
            let is_unknown = match self.is_unknown(&key).await {
                Err(error) if crate::damage(&error).is_some() => false,
                answer => answer?,
            };
            if is_unknown {
                unknown.insert(key);
            }
        }
        Ok(unknown)
    }
    async fn is_unknown(&self, key: &DocumentKey) -> Result<bool> {
        if self.0.scheduler.follows(key) {
            return Ok(false);
        }
        let queue = self.store().get(QUEUE, &key.storage_key()).await?;
        Ok(queue.value.is_none()
            && self.latest(HEAD, &key.storage_key()).await?.value.is_none()
            && !self.store().is_purged(&key.document_id).await?)
    }
    /// The model that this host lacks for these actions on a document.
    async fn missing_model(
        &self,
        key: &DocumentKey,
        actions: &[&Action],
    ) -> Result<Option<ModelUnavailable>> {
        let head = self.head(key).await?.1;
        // A document that is not created yet takes its model from the creation
        // that waits with the other actions.
        let kind = match &head {
            Some(head) => Some(head.document.header.document_type.as_str()),
            None => {
                let created = actions.iter().find(|a| a.kind == "CREATE_DOCUMENT");
                created.and_then(|a| a.input["model"].as_str())
            }
        };
        let Some(kind) = kind else { return Ok(None) };
        let current = match &head {
            Some(head) => self.check_head(head),
            None => self.check_model(kind, 0),
        };
        // An accepted upgrade needs its target version as well.
        let targets = actions
            .iter()
            .filter(|a| a.kind == "UPGRADE_DOCUMENT")
            .filter_map(|a| u32::try_from(a.input["toVersion"].as_u64()?).ok());
        let mut checks = std::iter::once(current).chain(targets.map(|v| self.check_model(kind, v)));
        Ok(checks.find_map(Result::err))
    }
    /// The same for a job, with all documents that it writes to.
    pub(crate) async fn missing_for(&self, input: &Input) -> Result<Option<ModelUnavailable>> {
        for key in input.queues() {
            let own = input.actions.iter().filter(|_| key == input.key);
            let own: Vec<_> = own.collect();
            if let Some(missing) = self.missing_model(&key, &own).await? {
                return Ok(Some(missing));
            }
        }
        Ok(None)
    }

    /// The documents that wait for a missing model, and the jobs that cannot
    /// run: they write to such a document, or depend on a job that does.
    async fn unrunnable(
        &self,
        inputs: &BTreeMap<String, Input>,
    ) -> Result<(BTreeSet<DocumentKey>, BTreeSet<String>)> {
        let mut missing = BTreeSet::new();
        for key in inputs
            .values()
            .flat_map(Input::queues)
            .collect::<BTreeSet<_>>()
        {
            let own = inputs.values().filter(|i| i.key == key);
            let actions: Vec<_> = own.flat_map(|i| &i.actions).collect();
            if self.missing_model(&key, &actions).await?.is_some() {
                missing.insert(key);
            }
        }
        let mut held = BTreeSet::new();
        loop {
            let before = held.len();
            for (id, input) in inputs {
                if input.queues().iter().any(|key| missing.contains(key))
                    || input.parents.iter().any(|parent| held.contains(parent))
                {
                    held.insert(id.clone());
                }
            }
            if held.len() == before {
                return Ok((missing, held));
            }
        }
    }

    pub(crate) async fn inputs(
        &self,
        ids: impl Iterator<Item = String>,
    ) -> Result<BTreeMap<String, Input>> {
        let mut inputs = BTreeMap::new();
        for id in ids {
            // An input that cannot be read stays where it is, and the run of
            // its queue reports it.
            if let Some(input) = self.store().get(INPUT, &id).await?.value
                && let Ok(input) = serde_json::from_value(input)
            {
                inputs.insert(id, input);
            }
        }
        Ok(inputs)
    }

    /// Like [`Reactor::hold_unrunnable`] for the start of a host, which must
    /// not read the waiting writes of many documents. Then the next write or
    /// [`Reactor::recover_rest`] does it first, before any job runs.
    pub async fn hold_at_start(&self) -> Result<usize> {
        let (queues, held) = futures::try_join!(
            self.store().scan(QUEUE, "", None, AT_START),
            self.store().scan(HELD, "", None, AT_START)
        )?;
        let nothing = self.shares() && held.is_empty();
        if nothing || queues.len().max(held.len()) < AT_START as usize {
            return self.hold_unrunnable().await;
        }
        *self.0.unheld.lock().await = true;
        Ok(0)
    }
    /// Do what [`Reactor::hold_at_start`] left.
    pub(crate) async fn settle_held(&self) -> Result<()> {
        let mut unheld = self.0.unheld.lock().await;
        if *unheld {
            let writes = Box::pin(self.durable().hold_unrunnable()).await?;
            *unheld = false;
            if writes > 0 {
                tracing::warn!(
                    writes,
                    "accepted writes wait for a missing model. They run at the first start that has it"
                );
            }
        }
        Ok(())
    }

    /// Take accepted writes whose model is gone out of the queues, and put
    /// back those whose model returned. A held write keeps its job, its signed
    /// input and its place, so nothing is lost, and a queue that it shared with
    /// another document moves on. Call this only during startup, before
    /// `recover`.
    ///
    /// With a shared store this holds nothing new, because another process can
    /// have the model. What was held before still comes back. The other
    /// processes took edits meanwhile, so it goes behind them.
    pub async fn hold_unrunnable(&self) -> Result<usize> {
        let shares = self.shares();
        for _ in 0..MAX_TRIES {
            if shares && self.store().scan(HELD, "", None, 1).await?.is_empty() {
                self.set_held(Held::default());
                return Ok(0);
            }
            let mut queues = BTreeMap::new();
            for entry in self.entries(QUEUE).await? {
                let queue: Queue = serde_json::from_value(entry.value)?;
                queues.insert(entry.key, (entry.revision, queue));
            }
            let mut parked = BTreeMap::<String, u64>::new();
            let mut revisions = BTreeMap::new();
            for entry in self.entries(HELD).await? {
                revisions.insert(entry.key.clone(), entry.revision);
                parked.insert(entry.key, serde_json::from_value(entry.value)?);
            }
            if queues.is_empty() && parked.is_empty() {
                self.set_held(Held::default());
                return Ok(0);
            }
            let waiting = queues.values().flat_map(|(_, queue)| &queue.jobs);
            let ids: BTreeSet<_> = waiting.chain(parked.keys()).cloned().collect();
            let mut inputs = self.inputs(ids.into_iter()).await?;
            let (mut documents, mut held) = self.unrunnable(&inputs).await?;
            if shares {
                held.retain(|id| parked.contains_key(id));
                // The other processes accept writes to them.
                documents.clear();
            }
            // Held writes were accepted before the ones that still wait.
            let mut first: Vec<_> = parked.keys().collect();
            first.sort_by_key(|id| parked[*id]);
            let mut lines: Vec<Vec<_>> = queues
                .values()
                .map(|(_, queue)| queue.jobs.iter().collect())
                .collect();
            let place = if shares { lines.len() } else { 0 };
            lines.insert(place, first);
            let order: Vec<String> = accepted_order(&lines, &inputs)
                .into_iter()
                .cloned()
                .collect();

            let mut batch = Commit::default();
            let mut changed = BTreeSet::new();
            for (place, id) in order.iter().enumerate() {
                let place = place as u64;
                if !shares && held.contains(id) && parked.get(id) != Some(&place) {
                    batch.put(HELD, id, json!(place));
                }
                if parked.contains_key(id) && !held.contains(id) {
                    let revision = revisions.get(id).copied().unwrap_or_default();
                    batch.guard(HELD, id, revision).delete(HELD, id);
                    for key in inputs.get(id).into_iter().flat_map(Input::queues) {
                        let name = key.storage_key();
                        if !queues.contains_key(&name) {
                            let (revision, queue) = self.record::<Queue>(QUEUE, &name).await?;
                            queues.insert(name.clone(), (revision, queue.unwrap_or_default()));
                        }
                        if let Some((_, queue)) = queues.get_mut(&name) {
                            queue.jobs.push_back(id.clone());
                        }
                        changed.insert(name);
                    }
                }
            }
            if shares {
                let back = order.iter().filter(|id| parked.contains_key(*id));
                let back = back.filter(|id| !held.contains(*id));
                let back = back.filter_map(|id| Some((id, inputs.remove(id)?)));
                self.move_behind(back.unzip(), &mut queues, &mut batch)
                    .await?;
            }
            let places: HashMap<_, _> = order.iter().enumerate().map(|(i, id)| (id, i)).collect();
            for (name, (revision, queue)) in &mut queues {
                let count = queue.jobs.len();
                queue.jobs.retain(|id| !held.contains(id));
                if queue.jobs.len() == count && !changed.contains(name) {
                    continue;
                }
                batch.guard(QUEUE, name, *revision);
                if queue.jobs.is_empty() {
                    batch.delete(QUEUE, name);
                } else {
                    queue
                        .jobs
                        .make_contiguous()
                        .sort_by_key(|id| places.get(id));
                    batch.put(QUEUE, name, json!(queue));
                }
            }
            if !batch.changes.is_empty() {
                match self.store().commit(batch).await {
                    Err(error) if error.is_conflict() => continue,
                    result => result?,
                };
            }
            let writes = held.len();
            self.set_held(Held { writes, documents });
            return Ok(writes);
        }
        Err(over_limit())
    }
    /// Give these jobs times behind everything that is stored or waits, as if
    /// they came now. A time that a client chose stays, and so does everything
    /// from a peer. A peer has it already, also if this server signed it once.
    async fn move_behind(
        &self,
        (ids, mut inputs): (Vec<&String>, Vec<Input>),
        queues: &mut BTreeMap<String, (u64, Queue)>,
        batch: &mut Commit,
    ) -> Result<()> {
        let sent_here = inputs
            .iter_mut()
            .filter(|input| input.source_peer.is_none());
        for action in sent_here.flat_map(|input| &mut input.actions) {
            let time = parse_millis(&action.timestamp_utc_ms)?;
            // A client that writes its times in another way chose this one. The
            // signature covers the text.
            let made_here = action.timestamp_utc_ms == millis_iso(time)?;
            let signed = self.identity().signed_at(action).filter(|_| made_here);
            if signed.is_some_and(|signed| is_own_time(signed, time)) {
                action.set_own_time(time)?;
            }
        }
        let followed = self.follow_queues(&mut inputs, queues).await?;
        if self.shares() {
            batch.guards.extend(followed.heads);
        }
        for (name, time) in followed.newest {
            if let Some((_, queue)) = queues.get_mut(&name) {
                queue.newest = queue.newest.max(Some(time));
            }
        }
        for (id, input) in ids.into_iter().zip(inputs) {
            batch.put(INPUT, id, json!(input));
        }
        Ok(())
    }
    fn set_held(&self, held: Held) {
        *self.0.held.write().unwrap_or_else(|e| e.into_inner()) = held;
    }
    /// Accepted writes that wait for a missing model, as of the last start.
    pub fn held_writes(&self) -> usize {
        self.0.held.read().unwrap_or_else(|e| e.into_inner()).writes
    }
    /// Refuse a new write to a document without its model. A document with
    /// held writes stays read only until they ran, so that none overtakes them.
    pub(crate) fn check_writable(&self, head: &Head) -> Result<(), ModelUnavailable> {
        self.check_head(head)?;
        let held = self.0.held.read().unwrap_or_else(|e| e.into_inner());
        if held.documents.contains(&head.document.key()) {
            return Err(ModelUnavailable(format!(
                "earlier writes to this {} wait for a model. Install it and restart",
                head.document.header.document_type
            )));
        }
        Ok(())
    }
    /// The held jobs that write to a document which is about to be erased, and
    /// the held jobs that depend on them. None of them can apply afterwards,
    /// so they must not block the erasure until the model returns.
    pub(crate) async fn held_dependents(&self, id: &str) -> Result<BTreeSet<String>> {
        let held = self.entries(HELD).await?.into_iter().map(|e| e.key);
        let inputs = self.inputs(held).await?;
        let mut found = BTreeSet::new();
        loop {
            let before = found.len();
            for (job, input) in &inputs {
                if input.queues().iter().any(|key| key.document_id == id)
                    || input.parents.iter().any(|parent| found.contains(parent))
                {
                    found.insert(job.clone());
                }
            }
            if found.len() == before {
                return Ok(found);
            }
        }
    }
    /// Forget an erased document in what `/ready` reports.
    pub(crate) async fn erased_held(&self, id: &str) -> Result<()> {
        let writes = self.entries(HELD).await?.len();
        {
            let mut held = self.0.held.write().unwrap_or_else(|e| e.into_inner());
            held.writes = writes;
            held.documents.retain(|key| key.document_id != id);
        }
        if !self.read_only_models().is_empty() {
            self.count_read_only().await?;
        }
        Ok(())
    }
}

/// Merge lines of jobs into one order that keeps each line and puts a job
/// after the jobs it depends on. Job ids do not sort by admission in a batch.
fn accepted_order<'a>(
    lines: &[Vec<&'a String>],
    inputs: &BTreeMap<String, Input>,
) -> Vec<&'a String> {
    let mut places = HashMap::new();
    let mut ids = vec![];
    for id in lines.iter().flatten() {
        places.entry(*id).or_insert_with(|| {
            ids.push(*id);
            ids.len() - 1
        });
    }
    let mut next = vec![BTreeSet::new(); ids.len()];
    for line in lines {
        for pair in line.windows(2) {
            next[places[pair[0]]].insert(places[pair[1]]);
        }
    }
    for (place, id) in ids.iter().enumerate() {
        for parent in inputs.get(*id).into_iter().flat_map(|i| &i.parents) {
            if let Some(&parent) = places.get(parent) {
                next[parent].insert(place);
            }
        }
    }
    let mut blocked = vec![0; ids.len()];
    next.iter().flatten().for_each(|&place| blocked[place] += 1);
    let mut ready: BTreeSet<_> = (0..ids.len()).filter(|&i| blocked[i] == 0).collect();
    let mut order = Vec::with_capacity(ids.len());
    while let Some(place) = ready.pop_first() {
        order.push(ids[place]);
        for &follower in &next[place] {
            blocked[follower] -= 1;
            if blocked[follower] == 0 {
                ready.insert(follower);
            }
        }
    }
    order
}
