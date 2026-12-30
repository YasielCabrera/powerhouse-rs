use crate::{
    Action, Admission, DocumentKey, Job, Reactor, WriteHandle,
    admission::Input,
    jobs::{BatchMeta, Known},
};
use anyhow::{Context, Result, ensure};
use ph_wire::Fault;
use ph_wire::validate_name;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use uuid::Uuid;

/// A batch imported from another Reactor. Document IDs are canonical,
/// never resolved as a slug. Row indexes and hashes are recomputed on
/// replay. Signed action IDs, inputs and timestamps must survive intact.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LoadPlan {
    pub key: String,
    pub document_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub document_type: Option<String>,
    pub scope: String,
    pub branch: String,
    pub operations: Vec<crate::Operation>,
    #[serde(default)]
    pub depends_on: Vec<String>,
    #[serde(default)]
    pub external_deps: Vec<String>,
}

impl LoadPlan {
    pub fn parse(mut jobs: serde_json::Value) -> Result<Vec<Self>> {
        for job in jobs.as_array_mut().context("expected jobs")? {
            for row in job["operations"]
                .as_array_mut()
                .context("expected operations")?
            {
                ph_wire::normalize_signatures(&mut row["action"])?;
            }
        }
        Ok(serde_json::from_value(jobs)?)
    }
    pub fn document_key(&self) -> DocumentKey {
        DocumentKey::new(&self.document_id, &self.branch)
    }
    pub fn as_plan(&self) -> Result<Plan> {
        let key = self.document_key();
        key.validate()?;
        ensure!(!self.operations.is_empty(), "empty import");
        for op in &self.operations {
            op.validate(&key)?;
            ensure!(op.action.scope == self.scope, "load scope mismatch");
            ensure!(
                op.action.signer_key().is_some(),
                Fault::SIGNED_ACTION_REQUIRED
            );
        }
        Ok(Plan {
            key: self.key.clone(),
            document_id_or_slug: self.document_id.clone(),
            scope: self.scope.clone(),
            branch: Some(self.branch.clone()),
            actions: self.operations.iter().map(|op| op.action.clone()).collect(),
            depends_on: self.depends_on.clone(),
        })
    }
}

/// The jobs of a batch before their commit.
struct Planned {
    keys: Vec<String>,
    inputs: Vec<Input>,
    meta: BatchMeta,
}
impl Planned {
    async fn accept(self, reactor: &Reactor) -> Result<Batch> {
        let known = Known::new(self.meta);
        let handles = reactor.enqueue(self.inputs, Some(known)).await?;
        Ok(Batch::of(self.keys, handles))
    }
    async fn submit(self, reactor: &Reactor) -> Result<Batch> {
        let submitted = reactor.submit_inputs(self.inputs, Some(self.meta));
        Ok(Batch::of(self.keys, submitted.await?))
    }
}

struct Import {
    channel: String,
    types: BTreeMap<DocumentKey, String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Plan {
    pub key: String,
    pub document_id_or_slug: String,
    pub scope: String,
    pub branch: Option<String>,
    pub actions: Vec<Action>,
    #[serde(default)]
    pub depends_on: Vec<String>,
}

pub struct Batch {
    pub jobs: Vec<(String, WriteHandle)>,
}
impl Batch {
    fn of(keys: Vec<String>, handles: Vec<WriteHandle>) -> Self {
        Self {
            jobs: keys.into_iter().zip(handles).collect(),
        }
    }
    /// Jobs are independently committed. Failed dependencies unblock their
    /// successors just like successful ones.
    pub async fn wait(&self) -> Result<BTreeMap<String, Job>> {
        let mut outcomes = BTreeMap::new();
        for (name, h) in &self.jobs {
            outcomes.insert(name.clone(), h.wait_status(true).await?);
        }
        Ok(outcomes)
    }
}

fn order(plans: &[Plan]) -> Result<Vec<usize>> {
    let index: BTreeMap<_, _> = plans
        .iter()
        .enumerate()
        .map(|(i, p)| (p.key.as_str(), i))
        .collect();
    ensure!(
        !plans.is_empty() && index.len() == plans.len(),
        "missing or duplicate batch job key"
    );
    let mut remaining = vec![0; plans.len()];
    let mut edges = vec![Vec::new(); plans.len()];
    let mut ready = VecDeque::new();
    for (idx, plan) in plans.iter().enumerate() {
        validate_name(&plan.key)?;
        ensure!(
            plan.actions.iter().all(|a| a.scope == plan.scope),
            "mixed batch scopes"
        );
        let parents: BTreeSet<_> = plan.depends_on.iter().collect();
        remaining[idx] = parents.len();
        if parents.is_empty() {
            ready.push_back(idx)
        }
        for parent in parents {
            let from = *index
                .get(parent.as_str())
                .with_context(|| format!("unknown batch dependency {parent}"))?;
            edges[from].push(idx);
        }
    }
    let mut sorted = Vec::with_capacity(plans.len());
    while let Some(idx) = ready.pop_front() {
        sorted.push(idx);
        for &child in &edges[idx] {
            remaining[child] -= 1;
            if remaining[child] == 0 {
                ready.push_back(child);
            }
        }
    }
    ensure!(sorted.len() == plans.len(), "cyclic batch dependencies");
    Ok(sorted)
}

impl Reactor {
    /// Store these jobs together and start them. They can still come after their
    /// caller went away, so send them again with the same action IDs.
    pub async fn submit_batch(&self, plans: Vec<Plan>, admission: Admission) -> Result<Batch> {
        self.prepare_plans(plans, Some(admission), None)
            .await?
            .submit(self)
            .await
    }
    fn check_batch(&self, jobs: usize) -> Result<()> {
        let most = self.config().max_actions;
        let what = || format!("a batch has {jobs} jobs");
        ensure!(jobs <= most, self.exceeded(what(), "maxActions", most));
        Ok(())
    }
    pub async fn accept_batch(&self, plans: Vec<Plan>, admission: Admission) -> Result<Batch> {
        self.prepare_plans(plans, Some(admission), None)
            .await?
            .accept(self)
            .await
    }
    pub async fn accept_load_batch(&self, peer: &str, jobs: Vec<LoadPlan>) -> Result<Batch> {
        let planned = self.prepare_load_batch(peer, jobs).await?;
        planned.accept(self).await
    }
    /// Resolve existing dependencies to a terminal write before admission.
    /// Persist the remaining dependencies in the same commit as the jobs.
    async fn prepare_load_batch(&self, peer: &str, jobs: Vec<LoadPlan>) -> Result<Planned> {
        validate_name(peer)?;
        self.check_batch(jobs.len())?;
        let mut types = BTreeMap::new();
        let mut plans = Vec::with_capacity(jobs.len());
        for item in &jobs {
            let key = item.document_key();
            let plan = item.as_plan()?;
            for ty in item.document_type.as_deref().into_iter().chain(
                item.operations
                    .iter()
                    .filter(|o| o.action.kind == "CREATE_DOCUMENT")
                    .filter_map(|o| o.action.input["model"].as_str()),
            ) {
                validate_name(ty)?;
                ensure!(
                    types
                        .insert(key.clone(), ty.to_owned())
                        .is_none_or(|prev| prev == ty),
                    "mixed document types in import"
                );
            }
            plans.push(plan);
        }
        order(&plans)?;
        let mut external = BTreeSet::new();
        for item in jobs {
            let key = item.document_key();
            if let Some(head) = self.head(&key).await?.1 {
                let ty = head.document.header.document_type;
                ensure!(
                    types.get(&key).is_none_or(|v| v == &ty),
                    "document type mismatch"
                );
                types.insert(key, ty);
            } else {
                ensure!(types.contains_key(&key), "missing document type in import");
            }
            external.extend(item.external_deps);
        }
        for id in external {
            // This terminal receipt may be removed by a later purge.
            // This check is final, so do not attach it to a pending job.
            self.handle(&id).await?.wait_status(false).await?;
        }
        self.prepare_plans(
            plans,
            None,
            Some(Import {
                channel: peer.into(),
                types,
            }),
        )
        .await
    }
    pub async fn load_batch(
        &self,
        peer: &str,
        jobs: Vec<LoadPlan>,
    ) -> Result<BTreeMap<String, Job>> {
        let planned = self.prepare_load_batch(peer, jobs).await?;
        let completed = planned.submit(self).await?.wait().await?;
        for info in completed.values() {
            info.ensure_success()?;
        }
        Ok(completed)
    }
    async fn prepare_plans(
        &self,
        plans: Vec<Plan>,
        admission: Option<Admission>,
        import: Option<Import>,
    ) -> Result<Planned> {
        self.check_batch(plans.len())?;
        let sorted = order(&plans)?;
        let ids: BTreeMap<_, _> = plans
            .iter()
            .map(|p| (p.key.clone(), Uuid::now_v7().to_string()))
            .collect();
        let mut inputs = vec![];
        let mut keys = vec![];
        for i in sorted {
            let p = &plans[i];
            let key = DocumentKey::new(
                &p.document_id_or_slug,
                p.branch.as_deref().unwrap_or("main"),
            );
            let (key, mode) = if let Some(load) = &import {
                let document_type = load.types.get(&key).context("missing import type")?.clone();
                let peer = Admission::Peer {
                    channel: load.channel.clone(),
                    document_type,
                };
                (key, peer)
            } else {
                (
                    self.resolve(&key).await?,
                    admission.clone().context("missing batch admission")?,
                )
            };
            let mut input = self.prepare_input(&key, p.actions.clone(), mode).await?;
            input.parents = p
                .depends_on
                .iter()
                .map(|parent| ids[parent].clone())
                .collect();
            inputs.push(input);
            keys.push(p.key.clone());
        }
        // A blocked worker exits without keeping a permit. Store the
        // reverse links on the predecessor before atomically admitting
        // the plan. A restart can also derive progress from the FIFOs.
        let mut successors = BTreeMap::<&str, BTreeSet<DocumentKey>>::new();
        for input in &inputs {
            for id in &input.parents {
                successors.entry(id).or_default().insert(input.key.clone());
            }
        }
        let targets = keys
            .iter()
            .map(|name| successors.remove(ids[name].as_str()).unwrap_or_default())
            .collect::<Vec<_>>();
        for (input, targets) in inputs.iter_mut().zip(targets) {
            input.successors = targets.into_iter().collect();
        }
        let meta = BatchMeta::of(keys.iter().map(|key| ids[key].clone()).collect());
        Ok(Planned { keys, inputs, meta })
    }
}
