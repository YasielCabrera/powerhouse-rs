use crate::{Privacy, scan};
use anyhow::{Context, Result, ensure};
use ph_rt::duty::{Budget, Duty, Moment, Next};
use ph_sdk::reactor::{Inventory, PurgeOptions};
use ph_store::{Commit, Lease, StoreError};
use ph_sync::Unconfirmed;
use ph_wire::Fault;
use ph_wire::{millis_iso, parse_millis, validate_name};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::atomic::{AtomicBool, Ordering::SeqCst},
    time::Duration,
};
use tokio::sync::Mutex;
use uuid::Uuid;

const REQUESTS: &str = "privacy.requests";
const AUDIT: &str = "privacy.audit";

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ErasurePlan {
    pub max_purge_operations: u64,
    pub items: Vec<PlanItem>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PlanItem {
    pub document_id: String,
    pub expanded_from: Option<String>,
    pub live: bool,
    pub operation_count: u64,
    pub group_referencers: BTreeSet<String>,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum RequestStatus {
    Open,
    Complete,
    Failed,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ItemStatus {
    Waiting,
    Purging,
    Purged,
    Erased,
    Failed,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ErasureRequest {
    pub request_id: String,
    pub subject_hash: Option<String>,
    pub requested_by: String,
    pub requested_at: String,
    pub deadline: String,
    pub status: RequestStatus,
    /// See [`Privacy::with_recovery`]. It is computed for the answer.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub recoverable_until: Option<String>,
    pub items: Vec<ErasureItem>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ErasureItem {
    pub document_id: String,
    pub status: ItemStatus,
    pub allow_large: bool,
    pub marker_ordinal: Option<u64>,
    pub last_error: Option<String>,
    pub updated_at: String,
    /// When the last operation of the document was deleted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub purged_at: Option<String>,
    /// Steps that failed since the last one that succeeded.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub attempts: u32,
    /// No step runs before this time, in milliseconds since 1970.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry_at: Option<i64>,
    /// What the audit says about the peers so far.
    #[serde(default, skip_serializing_if = "Told::is_empty")]
    told: Told,
}
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
struct Told {
    /// A keyed hash of the peers in the last entry `waiting`.
    #[serde(skip_serializing_if = "Option::is_none")]
    waiting: Option<String>,
    /// Keyed hashes of the channels whose refusal has its entry.
    #[serde(skip_serializing_if = "BTreeSet::is_empty")]
    refused: BTreeSet<String>,
    /// The peers of an erased drive, after the entry about its marker. The
    /// next step deletes their channels.
    #[serde(skip_serializing_if = "Option::is_none")]
    removes: Option<BTreeSet<Peer>>,
}
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
struct Peer {
    remote: String,
    id: String,
}
impl Told {
    fn is_empty(&self) -> bool {
        *self == Self::default()
    }
}
fn is_zero(count: &u32) -> bool {
    *count == 0
}

fn audit(
    batch: &mut Commit,
    request: &str,
    id: Option<&str>,
    event: &str,
    detail: Value,
    at: &str,
) {
    let key = format!("{request}/{}", Uuid::now_v7());
    batch.guard(AUDIT, &key, 0).put(
        AUDIT,
        &key,
        json!({
            "requestId":request,"documentId":id,"event":event,"at":at,"detail":detail
        }),
    );
}
impl Privacy {
    pub async fn plan(&self, ids: Vec<String>) -> Result<ErasurePlan> {
        ensure!(
            !ids.is_empty() && ids.len() <= 4096,
            "invalid number of documents"
        );
        for id in &ids {
            validate_name(id)?;
        }
        let mut inventory = self.host.reactor.inventory();
        inventory.read(&ids).await?;
        let mut sources = BTreeMap::new();
        for id in ids {
            ensure!(
                inventory.get(&id).is_some() || self.host.reactor.store().is_purged(&id).await?,
                Fault::DOCUMENT_NOT_FOUND
            );
            sources.insert(id, None);
        }
        // Expand only exclusive children. A file that still belongs to a
        // surviving drive must remain live there.
        loop {
            let mut added = BTreeMap::new();
            for id in sources.keys() {
                let children = inventory.get(id).map(|drive| &drive.children);
                for child in children.into_iter().flatten() {
                    if !sources.contains_key(child)
                        && inventory.parents(child).all(|p| sources.contains_key(p))
                    {
                        added.insert(child.clone(), Some(id.clone()));
                    }
                }
            }
            if added.is_empty() {
                break;
            }
            inventory.read(added.keys()).await?;
            sources.extend(added);
        }
        // Topologically order members before parents and references before
        // the groups they use. Cycles require an explicit operator decision.
        let mut pending: BTreeSet<String> = sources.keys().cloned().collect();
        let mut items = vec![];
        while !pending.is_empty() {
            let ready: Vec<_> = pending
                .iter()
                .filter(|id| {
                    inventory.get(id).is_none_or(|d| {
                        d.children.is_disjoint(&pending)
                            && d.group_referencers.is_disjoint(&pending)
                    })
                })
                .cloned()
                .collect();
            ensure!(!ready.is_empty(), "ErasureDependencyCycleError");
            for id in ready {
                pending.remove(&id);
                let info = inventory.get(&id).cloned().unwrap_or_default();
                // It takes no operation that deletes it.
                let live = info.live && !self.host.reactor.is_closed_group(&id).await?;
                items.push(PlanItem {
                    expanded_from: sources[&id].clone(),
                    document_id: id,
                    live,
                    operation_count: info.operation_count,
                    group_referencers: info.group_referencers,
                });
            }
        }
        Ok(ErasurePlan {
            max_purge_operations: self.options.max_purge_operations,
            items,
        })
    }
    pub async fn request(
        &self,
        ids: Vec<String>,
        requested_by: &str,
        deadline: Option<i64>,
        large: Vec<String>,
    ) -> Result<ErasureRequest> {
        validate_name(requested_by)?;
        let plan = self.plan(ids.clone()).await?;
        ensure!(
            !plan.items.iter().any(|i| i.live),
            Fault::DOCUMENT_NOT_DELETED.because("delete live documents before requesting erasure")
        );
        ensure!(
            large
                .iter()
                .all(|id| plan.items.iter().any(|i| i.document_id == *id)),
            "allowLarge outside request"
        );
        let now = i64::try_from(self.host.reactor.store().now_ms().await?)?;
        let at = millis_iso(now)?;
        let deadline = millis_iso(
            deadline.unwrap_or(now.saturating_add(i64::try_from(self.options.deadline_ms)?)),
        )?;
        let key = Uuid::now_v7().to_string();
        let mut batch = Commit::default();
        let mut items = Vec::new();
        audit(
            &mut batch,
            &key,
            None,
            "requested",
            json!({"ids":ids,"deadline":deadline,"allowLarge":large}),
            &at,
        );
        for item in plan.items {
            if let Some(parent) = item.expanded_from {
                audit(
                    &mut batch,
                    &key,
                    Some(&item.document_id),
                    "expanded",
                    json!({"drive":parent}),
                    &at,
                );
            }
            items.push(ErasureItem {
                status: ItemStatus::Waiting,
                allow_large: large.contains(&item.document_id),
                document_id: item.document_id,
                marker_ordinal: None,
                last_error: None,
                updated_at: at.clone(),
                purged_at: None,
                attempts: 0,
                retry_at: None,
                told: Told::default(),
            });
        }
        let request = ErasureRequest {
            request_id: key.clone(),
            subject_hash: None,
            requested_by: format!("hmac:{}", self.secret.subject_hash(requested_by)),
            requested_at: at,
            deadline,
            status: RequestStatus::Open,
            recoverable_until: None,
            items,
        };
        batch
            .guard(REQUESTS, &key, 0)
            .put(REQUESTS, key, json!(request));
        self.host.reactor.store().commit(batch).await?;
        self.wake.notify_one();
        Ok(request)
    }
    pub async fn status(&self, id: &str) -> Result<ErasureRequest> {
        validate_name(id)?;
        let stored = self.host.reactor.store().get(REQUESTS, id).await?;
        let stored = stored.value.context(Fault::ERASURE_REQUEST_NOT_FOUND)?;
        let mut request: ErasureRequest = serde_json::from_value(stored)?;
        request.recoverable_until = self.recoverable_until(&request)?;
        Ok(request)
    }
    /// The end of the last copy that the platform keeps for a recovery. None
    /// before the last document of the request is purged.
    fn recoverable_until(&self, request: &ErasureRequest) -> Result<Option<String>> {
        let Some(kept) = self.recovery else {
            return Ok(None);
        };
        let mut last = 0;
        for item in &request.items {
            let done = matches!(item.status, ItemStatus::Purged | ItemStatus::Erased);
            // An earlier version did not store the time of the purge.
            let at = item.purged_at.as_ref().or(done.then_some(&item.updated_at));
            let Some(at) = at else { return Ok(None) };
            last = last.max(parse_millis(at)?);
        }
        let end = last.saturating_add(i64::try_from(kept.as_millis())?);
        millis_iso(end).map(Some)
    }
    pub async fn audit(&self, id: &str) -> Result<Vec<Value>> {
        Uuid::parse_str(id)?;
        Ok(scan(&self.host.reactor, AUDIT, &format!("{id}/"))
            .await?
            .into_iter()
            .map(|e| e.value)
            .collect())
    }
    /// At most one purge is in progress across the deployment. Two hosts may
    /// call tick. Only a live lease holder can move a request or append audit.
    /// Returns 0 while another host has the lease.
    pub async fn tick(&self) -> Result<usize> {
        let mut turn = Turn::default();
        while !self.go_on(&mut turn, &Budget::unlimited()).await? {}
        if !turn.away {
            let _guard = self.lock.lock().await;
            self.index.catch_up().await?;
        }
        Ok(turn.moved)
    }
    /// Take steps of a turn while the budget lasts. True after the last one. An
    /// item that has its next step at once also ends the call.
    async fn go_on(&self, turn: &mut Turn, budget: &Budget) -> Result<bool> {
        let _guard = self.lock.lock().await;
        let store = self.host.reactor.store();
        let owner = Uuid::new_v4().to_string();
        let acquired = store
            .acquire_lease("privacy.erasure", &owner, self.lease_ms)
            .await;
        let mut lease = match acquired {
            Err(StoreError::Conflict(_)) => {
                turn.away = true;
                return Ok(true);
            }
            acquired => acquired?,
        };
        let result = self.advance(&mut lease, turn, budget).await;
        let release = store.release_lease(&lease).await;
        let done = result?;
        release?;
        Ok(done)
    }
    /// The time until an open request has something to do. A step that failed
    /// has a time of its own.
    async fn due(&self) -> Result<Option<Duration>> {
        let now = self.now().await?;
        let interval = self.options.interval_ms;
        let mut due = None::<u64>;
        for row in scan(&self.host.reactor, REQUESTS, "").await? {
            // One that cannot be read was reported during the turn.
            let Ok(req) = serde_json::from_value::<ErasureRequest>(row.value) else {
                continue;
            };
            if req.status == RequestStatus::Complete {
                continue;
            }
            let open = req.items.iter().filter(|i| i.status != ItemStatus::Erased);
            let waits = open.map(|item| {
                let retry = item.retry_at.and_then(|at| u64::try_from(at - now).ok());
                retry.filter(|wait| *wait > 0).unwrap_or(interval)
            });
            due = waits.chain(due).min();
        }
        Ok(due.map(Duration::from_millis))
    }
    /// The documents whose erasure is requested and has not ended. Each peer
    /// that has one still needs its channel.
    pub async fn erasing(&self) -> Result<BTreeSet<String>> {
        let rows = scan(&self.host.reactor, REQUESTS, "").await?;
        let requests = rows.into_iter().filter_map(|row| {
            // One that cannot be read was reported during the turn.
            let request = serde_json::from_value::<ErasureRequest>(row.value).ok();
            request.filter(|request| request.status != RequestStatus::Complete)
        });
        let items = requests.flat_map(|request| request.items);
        let open = items.filter(|item| item.status != ItemStatus::Erased);
        Ok(open.map(|item| item.document_id).collect())
    }
    async fn now(&self) -> Result<i64> {
        Ok(i64::try_from(self.host.reactor.store().now_ms().await?)?)
    }
    async fn advance(&self, lease: &mut Lease, turn: &mut Turn, budget: &Budget) -> Result<bool> {
        let store = self.host.reactor.store();
        // It can be old by now.
        turn.inventory = None;
        let mut requests = Vec::new();
        let rows = scan(&self.host.reactor, REQUESTS, "").await?;
        budget.rows(rows.len());
        for row in rows {
            match serde_json::from_value::<ErasureRequest>(row.value) {
                Ok(req) if req.status == RequestStatus::Complete => {}
                Ok(req) => requests.push((row.revision, req)),
                Err(error) => tracing::error!(
                    request = row.key,
                    "an erasure request cannot be read: {}",
                    ph_wire::reason(&error.into())
                ),
            }
        }
        // Finish a purge that was interrupted, and let new work go before the
        // items that failed.
        requests.sort_by_key(|(_, req)| {
            let fresh = |status| {
                let mut items = req.items.iter();
                items.any(|i| i.attempts == 0 && i.status == status)
            };
            match (fresh(ItemStatus::Purging), fresh(ItemStatus::Waiting)) {
                (true, _) => 0,
                (_, true) => 1,
                _ => 2,
            }
        });
        for (revision, mut req) in requests {
            let mut again = false;
            let mut batch = Commit::default();
            let mut dirty = false;
            let mut spent = false;
            for index in 0..req.items.len() {
                if spent {
                    break;
                }
                let item = &req.items[index];
                let name = (req.request_id.clone(), item.document_id.clone());
                if turn.done.contains(&name) {
                    continue;
                }
                let now = self.now().await?;
                if item.status == ItemStatus::Erased
                    || item.retry_at.is_some_and(|at| now < at)
                    || turn.purging && item.status != ItemStatus::Purged
                {
                    continue;
                }
                let step = self.depends(&req.items, index, turn).await;
                turn.done.insert(name);
                budget.item();
                spent = budget.spent();
                let step = match step {
                    Ok(true) => continue,
                    Ok(false) => {
                        let purges = [ItemStatus::Purging, ItemStatus::Failed];
                        turn.purging |= purges.contains(&item.status);
                        self.held(lease, self.step(&req, item, now, budget)).await?
                    }
                    Err(error) => Err(error),
                };
                if matches!(&step, Ok(Some(step)) if step.unfinished) {
                    // The next pass goes on with the same document.
                    let name = (req.request_id.clone(), item.document_id.clone());
                    turn.done.remove(&name);
                    turn.purging = false;
                    spent = true;
                    continue;
                }
                let at = millis_iso(self.now().await?)?;
                let id = item.document_id.clone();
                let item = &mut req.items[index];
                let events = match step {
                    Ok(None) if item.attempts == 0 => continue,
                    Ok(None) => {
                        let waits = item.status == ItemStatus::Waiting;
                        item.last_error = waits.then(|| AWAITING.to_owned());
                        vec![]
                    }
                    Ok(Some(step)) => {
                        if step.again {
                            turn.done.remove(&(req.request_id.clone(), id.clone()));
                            again = true;
                        }
                        if let Some(told) = step.told {
                            item.told = told;
                        }
                        if step.status == ItemStatus::Purged {
                            // An earlier version did not store the time.
                            let earlier = item.status == ItemStatus::Purged;
                            let since = if earlier { &item.updated_at } else { &at };
                            item.purged_at.get_or_insert(since.clone());
                        }
                        turn.purging |= step.status == ItemStatus::Purging;
                        item.status = step.status;
                        item.last_error = step.waits.map(str::to_owned);
                        item.marker_ordinal = step.marker.or(item.marker_ordinal);
                        item.updated_at.clone_from(&at);
                        turn.moved += 1;
                        step.events
                    }
                    Err(error) => {
                        let failed = self.failed(&req.request_id, item, &error).await?;
                        if let Some((event, detail)) = failed {
                            item.updated_at.clone_from(&at);
                            audit(&mut batch, &req.request_id, Some(&id), event, detail, &at);
                        }
                        dirty = true;
                        continue;
                    }
                };
                item.attempts = 0;
                item.retry_at = None;
                for (event, detail) in events {
                    audit(&mut batch, &req.request_id, Some(&id), event, detail, &at);
                }
                dirty = true;
            }
            let at = millis_iso(self.now().await?)?;
            let any = |status| req.items.iter().any(|i| i.status == status);
            if any(ItemStatus::Failed) {
                dirty |= req.status != RequestStatus::Failed;
                req.status = RequestStatus::Failed;
            } else if req.status == RequestStatus::Failed {
                req.status = RequestStatus::Open;
                audit(
                    &mut batch,
                    &req.request_id,
                    None,
                    "reopened",
                    Value::Null,
                    &at,
                );
                dirty = true;
            }
            if req.items.iter().all(|i| i.status == ItemStatus::Erased) {
                req.status = RequestStatus::Complete;
                audit(
                    &mut batch,
                    &req.request_id,
                    None,
                    "complete",
                    Value::Null,
                    &at,
                );
                dirty = true;
            }
            if dirty {
                let key = &req.request_id;
                batch
                    .guard(REQUESTS, key, revision)
                    .fence(lease)
                    .put(REQUESTS, key, json!(req));
                store.commit(batch).await?;
            }
            if spent || again {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Whether an earlier item of the request must be purged first: a member
    /// of this drive, or a document that uses this group. The marker of a member
    /// travels through the channels of its drive, so a drive also waits for a
    /// member that failed.
    async fn depends(&self, items: &[ErasureItem], at: usize, turn: &mut Turn) -> Result<bool> {
        let open: Vec<_> = items[..at]
            .iter()
            .filter(|i| !matches!(i.status, ItemStatus::Purged | ItemStatus::Erased))
            .collect();
        if open.is_empty() || matches!(items[at].status, ItemStatus::Purged) {
            return Ok(false);
        }
        let inventory = &mut turn.inventory;
        let inventory = inventory.get_or_insert_with(|| self.host.reactor.inventory());
        // The next items often have the same question.
        let next = items[at..].iter().take(64);
        inventory.read(next.map(|item| &item.document_id)).await?;
        let found = inventory.get(&items[at].document_id);
        Ok(found.is_some_and(|this| {
            open.iter().any(|i| {
                let id = &i.document_id;
                this.children.contains(id) || this.group_referencers.contains(id)
            })
        }))
    }

    /// Move one item. `None` leaves it as it is.
    async fn step(
        &self,
        req: &ErasureRequest,
        item: &ErasureItem,
        now: i64,
        budget: &Budget,
    ) -> Result<Option<Step>> {
        let id = &item.document_id;
        let sync = &self.host.sync;
        match item.status {
            ItemStatus::Waiting => {
                // The history of a closed group has no deletion to wait for.
                let pending = match self.host.reactor.is_closed_group(id).await? {
                    true => Default::default(),
                    false => sync.delete_pending(id).await?,
                };
                if !pending.is_empty() && now < parse_millis(&req.deadline)? {
                    let news = self.waiting(item, "delete", &pending);
                    return Ok(news.map(|(peers, detail)| Step {
                        waits: Some(AWAITING),
                        told: Some(Told {
                            waiting: Some(peers),
                            ..Told::default()
                        }),
                        ..Step::new(ItemStatus::Waiting, vec![("waiting", detail)])
                    }));
                }
                let mut events = vec![("purging", Value::Null)];
                if !pending.is_empty() {
                    let detail = json!({"deadline":req.deadline,"pending":self.peers(&pending)});
                    events.insert(0, ("deadline-passed", detail));
                }
                Ok(Some(Step::new(ItemStatus::Purging, events)))
            }
            ItemStatus::Purging | ItemStatus::Failed => {
                let options = PurgeOptions {
                    request_id: req.request_id.clone(),
                    max_operations: self.options.max_purge_operations,
                    allow_large: item.allow_large,
                };
                // A lost commit reply is ambiguous. Re-entering the purge first
                // checks for a committed marker.
                let limit = Duration::from_millis(self.options.purge_timeout_ms);
                let reactor = &self.host.reactor;
                let purge = async {
                    // This looks at the receipts of all documents, page by page.
                    while reactor.search_receipts(id).await? {
                        budget.rows(PURGE_ROWS);
                        if budget.spent() {
                            return Ok(None);
                        }
                    }
                    let marker = reactor.purge_in_pages(id, options).await?;
                    // Nobody sees the document any more. Its operations go in
                    // pages, and the store knows which ones are left.
                    loop {
                        match reactor.store().purge_rest().await {
                            Ok(true) => {}
                            Ok(false) => break,
                            // The rest of another document failed.
                            Err(_) if reactor.store().is_purge_done(id).await? => break,
                            Err(error) => return Err(error.into()),
                        }
                        budget.item();
                        budget.rows(PURGE_ROWS);
                        if budget.spent() {
                            return Ok(None);
                        }
                    }
                    anyhow::Ok(Some(marker))
                };
                let marker = ph_rt::time::timeout(limit, purge)
                    .await
                    .context("PurgeTimeoutError")??;
                let Some(marker) = marker else {
                    return Ok(Some(Step {
                        unfinished: true,
                        ..Step::new(item.status, vec![])
                    }));
                };
                sync.scrub_purged(id).await?;
                let detail = json!({"ordinal":marker.ordinal,
                    "removedRows":{"operations":marker.operations}});
                Ok(Some(Step {
                    marker: Some(marker.ordinal),
                    ..Step::new(ItemStatus::Purged, vec![("purged", detail)])
                }))
            }
            ItemStatus::Purged => {
                let Some(removes) = &item.told.removes else {
                    return self.settle(item, now).await;
                };
                let channels = sync.states_where(|ch| ch.drive == *id).await?;
                // One of them can be new since the last step.
                let mut all: BTreeSet<_> = removes.iter().cloned().collect();
                all.extend(channels.iter().map(|ch| self.peer(&ch.id, &ch.name)));
                if all.len() > removes.len() {
                    let told = Told {
                        removes: Some(all),
                        ..item.told.clone()
                    };
                    return Ok(Some(Step {
                        told: Some(told),
                        again: true,
                        ..Step::new(ItemStatus::Purged, vec![])
                    }));
                }
                for ch in channels {
                    sync.remove(ch.role, &ch.id).await?;
                }
                self.host.forget_permissions(id).await?;
                Ok(Some(Step {
                    told: Some(Told::default()),
                    ..Step::new(
                        ItemStatus::Erased,
                        vec![
                            ("remotes-removed", json!({"remotes":removes})),
                            ("permissions-erased", Value::Null),
                        ],
                    )
                }))
            }
            ItemStatus::Erased => Ok(None),
        }
    }

    /// Write down which peers have the marker of a purged document, before the
    /// next step deletes the channels that know it.
    async fn settle(&self, item: &ErasureItem, now: i64) -> Result<Option<Step>> {
        let (id, sync) = (&item.document_id, &self.host.sync);
        let pending = sync.marker_pending(id).await?;
        let purged = item.purged_at.as_ref().unwrap_or(&item.updated_at);
        let elapsed = now.saturating_sub(parse_millis(purged)?);
        let grace = i64::try_from(self.options.marker_grace_ms).unwrap_or(i64::MAX);

        let mut told = item.told.clone();
        let mut events = vec![];
        for peer in pending.iter().filter(|peer| peer.refused) {
            if told.refused.insert(self.secret.subject_hash(&peer.channel)) {
                let mut detail = json!(self.peer(&peer.id, &peer.name));
                detail["kind"] = json!("refusal");
                detail["branch"] = json!("main");
                events.push(("marker-undelivered", detail));
            }
        }
        if !pending.is_empty() && elapsed < grace {
            if let Some((peers, detail)) = self.waiting(item, "marker", &pending) {
                told.waiting = Some(peers);
                events.push(("waiting", detail));
            }
            let changed = !events.is_empty();
            return Ok(changed.then(|| Step {
                told: Some(told),
                ..Step::new(ItemStatus::Purged, events)
            }));
        }
        let (kind, ordinal) = ("outcome", item.marker_ordinal);
        events.push(if pending.is_empty() {
            ("marker-converged", json!({"kind":kind,"ordinal":ordinal}))
        } else {
            // One that has a new version since then did not take it either.
            let refused = |peer: &&Unconfirmed| {
                let channel = self.secret.subject_hash(&peer.channel);
                told.refused.contains(&channel)
            };
            let refused = self.peers(pending.iter().filter(refused));
            let detail = json!({"kind":kind,"ordinal":ordinal,"markerGraceExpired":true,
                "pending":self.peers(&pending),"refused":refused});
            ("marker-undelivered", detail)
        });
        let channels = sync.states_where(|ch| ch.drive == *id).await?;
        let channels = channels.iter().map(|ch| self.peer(&ch.id, &ch.name));
        told.removes = Some(channels.collect());
        Ok(Some(Step {
            told: Some(told),
            again: true,
            ..Step::new(ItemStatus::Purged, events)
        }))
    }
    /// The hash and the entry of the peers that did not confirm, if they are
    /// news. How the connections do is no news, because it can change with each
    /// attempt.
    fn waiting(
        &self,
        item: &ErasureItem,
        stage: &str,
        pending: &[Unconfirmed],
    ) -> Option<(String, Value)> {
        let peers = pending.iter();
        let peers: BTreeSet<_> = peers.map(|p| (&p.channel, p.state == "held")).collect();
        let peers = self.secret.subject_hash(&json!([stage, peers]).to_string());
        let detail = json!({"stage":stage,"pending":self.peers(pending)});
        (item.told.waiting.as_ref() != Some(&peers)).then_some((peers, detail))
    }
    fn peers<'a>(&self, peers: impl IntoIterator<Item = &'a Unconfirmed>) -> Vec<Value> {
        let mut peers: Vec<_> = peers.into_iter().collect();
        peers.sort_by_key(|peer| (&peer.name, &peer.channel));
        let peers = peers.into_iter().map(|peer| {
            let mut value = json!(self.peer(&peer.id, &peer.name));
            value["state"] = json!(peer.state);
            value["lastExchangeAt"] =
                json!(peer.last_exchange_at.and_then(|at| millis_iso(at).ok()));
            value
        });
        peers.collect()
    }
    /// A person can have put an identity or a credential into both.
    fn peer(&self, id: &str, name: &str) -> Peer {
        Peer {
            remote: self.hidden(name),
            id: self.hidden(id),
        }
    }
    fn hidden(&self, text: &str) -> String {
        ph_wire::redact(&self.secret.hide_identifiers(text))
    }

    /// Note why a step failed and when it runs again. Returns the audit of an
    /// error that needs an operator, once.
    async fn failed(
        &self,
        request: &str,
        item: &mut ErasureItem,
        error: &anyhow::Error,
    ) -> Result<Option<(&'static str, Value)>> {
        let reason = self.hidden(&format!("{error:#}"));
        // Counted from the end of the attempt, so that a purge that takes the
        // whole timeout leaves room for other requests.
        let doubled = 1_u64 << item.attempts.min(20);
        let delay = self.options.interval_ms.saturating_mul(2 * doubled);
        let delay = delay.min(LONGEST_DELAY_MS);
        item.attempts = item.attempts.saturating_add(1);
        item.retry_at = Some(self.now().await?.saturating_add(i64::try_from(delay)?));
        tracing::warn!(
            document = item.document_id,
            request,
            attempts = item.attempts,
            retry_ms = delay,
            "a step of an erasure failed: {reason}"
        );
        let text = error.to_string();
        let class = text.split(':').next().unwrap_or_default();
        let known = [
            "PurgeTooLargeError",
            "GroupInUseError",
            "DocumentNotDeletedError",
            "DocumentNotFoundError",
        ];
        let known = known.into_iter().find(|known| *known == class);
        let known = known.filter(|_| item.status != ItemStatus::Purged);
        let repeated =
            item.status == ItemStatus::Failed && item.last_error.as_ref() == Some(&reason);
        item.last_error = Some(reason);
        let Some(class) = known else { return Ok(None) };
        item.status = ItemStatus::Failed;
        Ok((!repeated).then(|| ("failed", json!({"error":class}))))
    }

    /// Run some work while this host keeps the lease. The work stops when
    /// another host has the lease.
    async fn held<T>(&self, lease: &mut Lease, work: impl Future<Output = T>) -> Result<T> {
        let store = self.host.reactor.store();
        // Many short steps can also take longer than the lease.
        if lease.expires_at_ms < store.now_ms().await? + self.lease_ms / 3 * 2 {
            *lease = store.renew_lease(lease, self.lease_ms).await?;
        }
        let done = tokio::sync::Notify::new();
        let work = async {
            let output = work.await;
            // A renewal that already started must end, because it changes the
            // fence that the next commit needs.
            done.notify_one();
            Ok(output)
        };
        let renewals = async {
            loop {
                tokio::select! {
                    biased;
                    () = done.notified() => return Ok(()),
                    () = ph_rt::time::sleep(Duration::from_millis(self.lease_ms / 3)) => {}
                }
                match store.renew_lease(lease, self.lease_ms).await {
                    Ok(next) => *lease = next,
                    Err(e @ (StoreError::LeaseLost(_) | StoreError::Conflict(_))) => return Err(e),
                    Err(error) => tracing::warn!(
                        "the lease of the erasure was not renewed: {}",
                        ph_wire::reason(&error.into())
                    ),
                }
            }
        };
        let (output, ()) = tokio::try_join!(work, renewals)?;
        Ok(output)
    }
}

const AWAITING: &str = "awaiting delete acknowledgement";
const LONGEST_DELAY_MS: u64 = 6 * 60 * 60_000;
/// About the rows of one page of a purge, for the budget.
const PURGE_ROWS: usize = 500;

/// The erasure in passes. In one turn, each item takes at most one step.
pub(crate) struct Erasure {
    privacy: Privacy,
    state: Mutex<State>,
    woken: AtomicBool,
}
#[derive(Default)]
struct State {
    turn: Option<Turn>,
    /// The requests are done for now, and the index of the subjects follows.
    indexes: bool,
    began: Option<Moment>,
}
impl Erasure {
    pub fn new(privacy: Privacy) -> Self {
        Self {
            privacy,
            state: Mutex::default(),
            woken: AtomicBool::new(false),
        }
    }
    async fn go_on(&self, state: &mut State, budget: &Budget) -> Result<Next> {
        let privacy = &self.privacy;
        if !state.indexes {
            let turn = state.turn.get_or_insert_default();
            if !privacy.go_on(turn, budget).await? {
                return Ok(Next::Now);
            }
            state.indexes = !turn.away;
            if state.indexes && budget.spent() {
                return Ok(Next::Now);
            }
        }
        if state.indexes {
            let _guard = privacy.lock.lock().await;
            while privacy.index.pass(budget).await? == Next::Now {
                if budget.spent() {
                    return Ok(Next::Now);
                }
            }
        }
        // Another host has the lease now, and it can stop.
        let away = state.turn.take().is_some_and(|turn| turn.away);
        state.indexes = false;
        let interval = Duration::from_millis(privacy.options.interval_ms);
        let due = privacy.due().await?.or(away.then_some(interval));
        Ok(due.map_or(Next::Change(None), Next::change_within))
    }
}
#[ph_rt::async_trait]
impl Duty for Erasure {
    fn name(&self) -> &str {
        "privacy.erasure"
    }
    async fn pass(&self, budget: &Budget) -> Result<Next> {
        let mut state = self.state.lock().await;
        let woken = self.woken.swap(false, SeqCst);
        // An index that is far behind does not hold up the requests.
        if state.turn.is_none() || state.indexes {
            // Changes of documents can come with each edit.
            let interval = Duration::from_millis(self.privacy.options.interval_ms);
            let rest = state.began.map(|at| at.rest(interval));
            let rest = rest.filter(|rest| !woken && !rest.is_zero());
            match rest {
                Some(rest) if state.turn.is_none() => return Ok(Next::after(rest)),
                Some(_) => {}
                None => {
                    *state = State {
                        began: Some(Moment::now()),
                        ..State::default()
                    };
                }
            }
        }
        let next = self.go_on(&mut state, budget).await;
        if next.is_err() {
            *state = State::default();
        }
        next
    }
    async fn woken(&self) {
        self.privacy.wake.notified().await;
        self.woken.store(true, SeqCst);
    }
}

/// What one turn has done and read so far.
#[derive(Default)]
struct Turn {
    /// The items that had their step, by request and document.
    done: BTreeSet<(String, String)>,
    moved: usize,
    /// Another host has the lease.
    away: bool,
    purging: bool,
    inventory: Option<Inventory>,
}
struct Step {
    status: ItemStatus,
    waits: Option<&'static str>,
    marker: Option<u64>,
    events: Vec<(&'static str, Value)>,
    /// The budget ended in the middle of the step.
    unfinished: bool,
    told: Option<Told>,
    /// The next step follows at once.
    again: bool,
}
impl Step {
    fn new(status: ItemStatus, events: Vec<(&'static str, Value)>) -> Self {
        Self {
            status,
            waits: None,
            marker: None,
            events,
            unfinished: false,
            told: None,
            again: false,
        }
    }
}
