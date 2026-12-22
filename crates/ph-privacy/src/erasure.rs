use crate::{Privacy, scan};
use anyhow::{Context, Result, ensure};
use ph_sdk::reactor::PurgeOptions;
use ph_store::{Commit, Lease};
use ph_wire::Fault;
use ph_wire::{millis_iso, parse_millis, validate_name};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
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
        let inventory = self.host.reactor.purge_inventory().await?;
        let mut sources = BTreeMap::new();
        for id in ids {
            validate_name(&id)?;
            ensure!(
                inventory.contains_key(&id) || self.host.reactor.store().is_purged(&id).await?,
                Fault::DOCUMENT_NOT_FOUND
            );
            sources.insert(id, None);
        }
        // Expand only exclusive children. A file that still belongs to a
        // surviving drive must remain live there.
        loop {
            let mut added = BTreeMap::new();
            for id in sources.keys() {
                let Some(drive) = inventory.get(id) else {
                    continue;
                };
                for child in &drive.children {
                    if !sources.contains_key(child)
                        && inventory[child]
                            .parents
                            .iter()
                            .all(|p| sources.contains_key(p))
                    {
                        added.insert(child.clone(), Some(id.clone()));
                    }
                }
            }
            if added.is_empty() {
                break;
            }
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
                    inventory.get(*id).is_none_or(|d| {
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
                items.push(PlanItem {
                    expanded_from: sources[&id].clone(),
                    document_id: id,
                    live: info.live,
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
        let plan = self.plan(ids).await?;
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
            json!({"deadline":deadline,"allowLarge":large}),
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
            });
        }
        let request = ErasureRequest {
            request_id: key.clone(),
            subject_hash: None,
            requested_by: format!("hmac:{}", self.secret.subject_hash(requested_by)),
            requested_at: at,
            deadline,
            status: RequestStatus::Open,
            items,
        };
        batch
            .guard(REQUESTS, &key, 0)
            .put(REQUESTS, key, json!(request));
        self.host.reactor.store().commit(batch).await?;
        Ok(request)
    }
    pub async fn status(&self, id: &str) -> Result<ErasureRequest> {
        validate_name(id)?;
        Ok(serde_json::from_value(
            self.host
                .reactor
                .store()
                .get(REQUESTS, id)
                .await?
                .value
                .context(Fault::ERASURE_REQUEST_NOT_FOUND)?,
        )?)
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
    pub async fn tick(&self) -> Result<usize> {
        let _guard = self.lock.lock().await;
        let store = self.host.reactor.store();
        let lease = store
            .acquire_lease("privacy.erasure", &Uuid::new_v4().to_string(), 60_000)
            .await?;
        let result = self.advance(&lease).await;
        let release = store.release_lease(&lease).await;
        let count = result?;
        release?;
        self.index.catch_up().await?;
        Ok(count)
    }
    async fn advance(&self, lease: &Lease) -> Result<usize> {
        let store = self.host.reactor.store();
        let now = i64::try_from(store.now_ms().await?)?;
        let at = millis_iso(now)?;
        let mut count = 0;
        let mut started = false;
        let mut rows = scan(&self.host.reactor, REQUESTS, "").await?;
        rows.sort_by_key(|r| {
            !r.value["items"]
                .as_array()
                .is_some_and(|items| items.iter().any(|i| i["status"] == "purging"))
        });
        for row in rows {
            let mut req: ErasureRequest = serde_json::from_value(row.value)?;
            if req.status != RequestStatus::Open {
                continue;
            }
            let key = &req.request_id;
            let mut batch = Commit::default();
            let mut dirty = false;
            for item in &mut req.items {
                let id = &item.document_id;
                let mut event = None;
                let mut detail = Value::Null;
                match item.status {
                    ItemStatus::Waiting => {
                        if started {
                            continue;
                        }
                        let pending = self.host.sync.delete_pending(id).await?;
                        if !pending.is_empty() && now < parse_millis(&req.deadline)? {
                            if item.last_error.as_deref() != Some("awaiting delete acknowledgement")
                            {
                                item.last_error = Some("awaiting delete acknowledgement".into());
                                event = Some("waiting");
                                detail = json!({"pending":pending.len()});
                            }
                        } else {
                            if !pending.is_empty() {
                                audit(
                                    &mut batch,
                                    key,
                                    Some(id),
                                    "deadline-passed",
                                    json!({"pending":pending.len()}),
                                    &at,
                                );
                            }
                            item.status = ItemStatus::Purging;
                            item.last_error = None;
                            event = Some("purging");
                            started = true;
                        }
                    }
                    ItemStatus::Purging => {
                        if started {
                            continue;
                        }
                        started = true;
                        let options = PurgeOptions {
                            request_id: key.clone(),
                            max_operations: self.options.max_purge_operations,
                            allow_large: item.allow_large,
                        };
                        // A lost commit reply is ambiguous. Re-entering
                        // purge_with first checks for a committed marker.
                        let purge = tokio::time::timeout(
                            std::time::Duration::from_millis(self.options.purge_timeout_ms),
                            self.host.reactor.purge_with(id, options),
                        )
                        .await
                        .unwrap_or_else(|_| Err(anyhow::anyhow!("PurgeTimeoutError")));
                        match purge {
                            Ok(marker) => {
                                self.host.sync.scrub_purged(id).await?;
                                item.status = ItemStatus::Purged;
                                item.last_error = None;
                                item.marker_ordinal = Some(marker.ordinal);
                                detail = json!({"markerOrdinal":marker.ordinal});
                                event = Some("purged");
                            }
                            Err(err) => {
                                let msg = err.to_string();
                                let class = msg.split(':').next().unwrap_or_default();
                                if matches!(
                                    class,
                                    "PurgeTooLargeError"
                                        | "GroupInUseError"
                                        | "DocumentNotDeletedError"
                                        | "DocumentNotFoundError"
                                ) {
                                    item.last_error = Some(class.to_owned());
                                    item.status = ItemStatus::Failed;
                                    event = Some("failed");
                                    detail = json!({"error":class});
                                } else if class != "PurgeBusyError" {
                                    return Err(err);
                                }
                            }
                        }
                    }
                    ItemStatus::Purged => {
                        let pending = self.host.sync.marker_pending(id).await?;
                        let elapsed = now.saturating_sub(parse_millis(&item.updated_at)?) as u64;
                        if !pending.is_empty() && elapsed < self.options.marker_grace_ms {
                            continue;
                        }
                        let state = if pending.is_empty() {
                            "marker-converged"
                        } else {
                            "marker-undelivered"
                        };
                        audit(
                            &mut batch,
                            key,
                            Some(id),
                            state,
                            json!({"pending":pending.len()}),
                            &at,
                        );
                        for ch in self
                            .host
                            .sync
                            .channels()
                            .await?
                            .into_iter()
                            .filter(|ch| ch.drive == *id)
                        {
                            self.host.sync.remove(ch.role, &ch.id).await?;
                        }
                        audit(
                            &mut batch,
                            key,
                            Some(id),
                            "remotes-removed",
                            Value::Null,
                            &at,
                        );
                        self.host
                            .edit_permissions(|p| {
                                p.remove_document(id);
                            })
                            .await?;
                        item.status = ItemStatus::Erased;
                        event = Some("permissions-erased");
                    }
                    _ => {}
                }
                if let Some(event) = event {
                    item.updated_at.clone_from(&at);
                    audit(&mut batch, key, Some(id), event, detail, &at);
                    count += 1;
                    dirty = true;
                }
                // Parent work waits for an earlier member that is still live.
                if matches!(item.status, ItemStatus::Waiting | ItemStatus::Failed) {
                    break;
                }
            }
            if req.items.iter().any(|i| i.status == ItemStatus::Failed) {
                req.status = RequestStatus::Failed;
            } else if req.items.iter().all(|i| i.status == ItemStatus::Erased) {
                req.status = RequestStatus::Complete;
                audit(&mut batch, key, None, "complete", Value::Null, &at);
            }
            if dirty {
                batch.guard(REQUESTS, key, row.revision).fence(lease).put(
                    REQUESTS,
                    key,
                    json!(req),
                );
                store.commit(batch).await?;
            }
        }
        Ok(count)
    }
}
