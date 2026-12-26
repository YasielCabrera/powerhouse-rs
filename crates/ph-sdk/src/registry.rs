//! Compare the installed models with the models that stored history uses.
//! A missing or edited model never stops a host by itself: its documents
//! become read only, or the difference is reported.
use anyhow::{Context, Result, ensure};
use ph_model::{Model, Registry};
use ph_reactor::{ModelUnavailable, Reactor, ReadOnlyModel};
use ph_store::{Commit, Store};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};

const PINS: &str = "runtime.definitions";
const USED: &str = "runtime.used-models";
const CURRENT: &str = "current";

/// A document type and a version. Version 0 stands for any version, for a
/// document that was created and never initialized.
pub type ModelSet = BTreeSet<(String, u32)>;

/// The types and versions of a registry.
pub fn model_set(catalog: &Registry) -> ModelSet {
    catalog
        .iter()
        .flat_map(|m| [(m.id().to_owned(), m.version()), (m.id().to_owned(), 0)])
        .collect()
}

/// What a change of the installed models may do.
#[derive(Clone, Debug, Default)]
pub struct ModelPolicy {
    /// Refuse a missing model, and an edit that can change stored results.
    pub strict: bool,
    /// Models that ran until now. Removing one that history uses is refused.
    pub previous: ModelSet,
}

/// An installed version whose definition is not the one that ran before.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ModelChange {
    /// The document type.
    pub document_type: String,
    /// The version.
    pub version: u32,
    /// Differences that can change stored results. Empty for a harmless edit.
    pub effects: Vec<String>,
}

/// What a check of the installed models found.
#[derive(Clone, Debug, Default)]
pub struct ModelReport {
    /// Every version in history that is not installed, including versions
    /// that documents have since left.
    pub missing: ModelSet,
    /// Versions whose definition changed.
    pub changed: Vec<ModelChange>,
    /// Documents without a model, which nobody can change.
    pub read_only: Vec<ReadOnlyModel>,
    /// Accepted writes that wait for a missing model.
    pub held: usize,
}

/// The models that the log used up to one position, so that a start reads
/// only the operations that arrived since the last one.
#[derive(Clone, Default, PartialEq, Serialize, Deserialize)]
struct Used {
    through: u64,
    versions: BTreeMap<String, BTreeSet<u32>>,
}
impl Used {
    /// Continue from the stored position, or read the whole log if a model
    /// seems to be missing: an erasure can have removed its last document.
    async fn load(store: &dyn Store, installed: &ModelSet, batch: &mut Commit) -> Result<Self> {
        let record = store.get(USED, CURRENT).await?;
        let stored: Self = match record.value {
            Some(value) => serde_json::from_value(value)?,
            None => Self::default(),
        };
        let mut used = stored.clone();
        if store.head().await? < used.through {
            used = Self::default();
        }
        used.read(store).await?;
        if stored.through > 0 && !used.missing(installed).is_empty() {
            used = Self::default();
            used.read(store).await?;
        }
        if used != stored {
            batch
                .guard(USED, CURRENT, record.revision)
                .put(USED, CURRENT, json!(used));
        }
        Ok(used)
    }
    async fn read(&mut self, store: &dyn Store) -> Result<()> {
        loop {
            let items = store.feed(self.through, 1024).await?;
            let done = items.len() < 1024;
            for item in items {
                self.through = item.ordinal;
                if item.stream.scope == crate::DOCUMENT {
                    self.record(&item.payload)?;
                }
            }
            if done {
                return Ok(());
            }
        }
    }
    fn record(&mut self, payload: &Value) -> Result<()> {
        let kind = payload["documentType"]
            .as_str()
            .context("missing document type")?;
        let op = &payload["operation"];
        let action = &op["action"];
        if action["type"] == "CREATE_DOCUMENT" {
            self.versions.entry(kind.into()).or_default();
        }
        if action["type"] == "UPGRADE_DOCUMENT"
            && op["error"].is_null()
            && op["deniedReason"].is_null()
        {
            let version = action["input"]["toVersion"]
                .as_u64()
                .context("missing model version")?;
            let versions = self.versions.entry(kind.into()).or_default();
            versions.insert(u32::try_from(version)?);
        }
        Ok(())
    }
    fn contains(&self, model: &Model) -> bool {
        self.versions
            .get(model.id())
            .is_some_and(|v| v.contains(&model.version()))
    }
    fn missing(&self, installed: &ModelSet) -> ModelSet {
        let used = self.versions.iter().flat_map(|(id, versions)| {
            let any = versions.is_empty().then_some(0);
            let each = versions.iter().copied().chain(any);
            each.map(|version| (id.clone(), version))
        });
        used.filter(|model| !installed.contains(model)).collect()
    }
}

fn names(models: &ModelSet) -> ModelUnavailable {
    let names: Vec<_> = models
        .iter()
        .map(|(id, version)| match version {
            0 => id.clone(),
            n => format!("{id} v{n}"),
        })
        .collect();
    ModelUnavailable(names.join(", "))
}

/// Stage the comparison with stored history. A package change commits it
/// together with its own records, so that no crash separates them.
pub async fn compare_models(
    store: &dyn Store,
    catalog: &Registry,
    policy: &ModelPolicy,
) -> Result<(Commit, ModelReport)> {
    let mut batch = Commit::default();
    let installed = model_set(catalog);
    let used = Used::load(store, &installed, &mut batch).await?;
    let missing = used.missing(&installed);
    let removed: ModelSet = missing.intersection(&policy.previous).cloned().collect();
    ensure!(removed.is_empty(), names(&removed));
    ensure!(!policy.strict || missing.is_empty(), names(&missing));
    let mut changed = vec![];
    for model in catalog.iter() {
        let (id, version) = (model.id(), model.version());
        let key = json!([id, version]).to_string();
        let digest = hex::encode(Sha256::digest(serde_json_canonicalizer::to_vec(&json!([
            model.definition()["model"],
            model.specification()
        ]))?));
        let pin = json!({"digest": digest, "contract": model.replay_contract()});
        let record = store.get(PINS, &key).await?;
        if record.value.as_ref() == Some(&pin) {
            continue;
        }
        if let Some(old) = record.value
            && used.contains(model)
        {
            // Earlier releases stored the digest alone.
            let effects = match old.as_str() {
                Some(old) if old == digest => None,
                Some(_) => Some(vec![
                    "an earlier release recorded this version without details".into(),
                ]),
                None => Some(model.replay_changes(&old["contract"])),
            };
            if let Some(effects) = effects {
                ensure!(
                    !policy.strict || effects.is_empty(),
                    "ModelDefinitionMismatch: {id} v{version}: {}",
                    effects.join(", ")
                );
                changed.push(ModelChange {
                    document_type: id.into(),
                    version,
                    effects,
                });
            }
        }
        batch
            .guard(PINS, &key, record.revision)
            .put(PINS, &key, pin);
    }
    let report = ModelReport {
        missing,
        changed,
        ..Default::default()
    };
    Ok((batch, report))
}

/// Run this at startup, before `Reactor::recover`. It holds accepted writes
/// for missing models and releases the ones whose model returned.
pub async fn check_models(reactor: &Reactor, policy: &ModelPolicy) -> Result<ModelReport> {
    let store = reactor.store();
    let mut report = loop {
        let (batch, report) = compare_models(store.as_ref(), &reactor.registry(), policy).await?;
        if batch.changes.is_empty() {
            break report;
        }
        match store.commit(batch).await {
            // Another server that uses this store starts at the same time.
            Err(error) if error.is_conflict() => {}
            result => {
                result?;
                break report;
            }
        }
    };
    if !report.missing.is_empty() {
        report.read_only = reactor.count_read_only().await?;
    }
    report.held = reactor.hold_unrunnable().await?;
    Ok(report)
}
