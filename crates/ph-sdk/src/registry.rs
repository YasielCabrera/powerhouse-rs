//! Compare the installed models with the models that stored history uses.
//! A missing or edited model never stops a host by itself: its documents
//! become read only, or the difference is reported.
use anyhow::{Context, Result, ensure};
use ph_model::{Model, Registry};
use ph_reactor::{ModelUnavailable, Reactor, ReadOnlyCount, ReadOnlyModel};
use ph_store::{Commit, Store, feed_around};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};

const PINS: &str = "runtime.definitions";
const USED: &str = "runtime.used-models";
const CURRENT: &str = "current";
/// The operations or documents that a limited check has in memory at once. It
/// runs while an app opens its window, so this comes on top of all the rest.
const BESIDE: u32 = 128;
/// The same in WebAssembly, where the memory is small and one operation can have
/// megabytes. Many small pages cost little if the store answers without a wait.
const FEW: u32 = 4;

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
    /// Read not more than about this many records of the store. The report is
    /// then perhaps not complete, and [`ModelCheck`] does the rest. It has no
    /// effect for a check that can refuse something.
    pub limit: Option<u32>,
}
impl ModelPolicy {
    fn limit(&self) -> Option<u32> {
        let refuses = self.strict || !self.previous.is_empty();
        self.limit.filter(|_| !refuses)
    }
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
    /// The check reached its limit, so more models can be missing.
    pub partial: bool,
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
    /// seems to be missing: an erasure can have removed its last document. False
    /// if there is more to read than the limit allows.
    async fn load(
        store: &dyn Store,
        installed: &ModelSet,
        batch: &mut Commit,
        limit: Option<u32>,
    ) -> Result<(Self, bool)> {
        let record = store.get(USED, CURRENT).await?;
        let stored: Self = match record.value {
            Some(value) => serde_json::from_value(value)?,
            None => Self::default(),
        };
        let mut used = stored.clone();
        if store.head().await? < used.through {
            used = Self::default();
        }
        let mut done = used.read(store, limit).await?;
        if done && stored.through > 0 && !used.missing(installed).is_empty() {
            let mut all = Self::default();
            // The record has each model that history uses, and perhaps more.
            if all.read(store, limit).await? {
                used = all;
            } else {
                done = false;
            }
        }
        if used != stored {
            batch
                .guard(USED, CURRENT, record.revision)
                .put(USED, CURRENT, json!(used));
        }
        Ok((used, done))
    }
    /// Read to the end of the log, or about this many operations. False if there
    /// can be more.
    async fn read(&mut self, store: &dyn Store, limit: Option<u32>) -> Result<bool> {
        let mut left = limit;
        let few = store.at_once().filter(|_| cfg!(target_arch = "wasm32"));
        let few = few.map(|_| FEW);
        loop {
            let page = left.map_or(1024, |left| left.min(BESIDE));
            let page = page.min(few.unwrap_or(page));
            let (items, damaged) = feed_around(store, self.through, page).await?;
            let done = items.len() + damaged.len() < page as usize;
            for damage in damaged {
                // Its document is not readable, so it needs no model.
                tracing::error!("{damage}, so nobody knows which model it needs");
                self.through = self.through.max(damage.position().unwrap_or_default());
            }
            for item in items {
                self.through = self.through.max(item.ordinal);
                if item.stream.scope == crate::DOCUMENT {
                    self.record(&item.payload)?;
                }
            }
            left = left.map(|left| left - page);
            if done || left == Some(0) {
                return Ok(done);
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

/// The key of the record about a model, the digest of the model and the record.
fn pin(model: &Model) -> Result<(String, String, Value)> {
    let key = json!([model.id(), model.version()]).to_string();
    let digest = hex::encode(Sha256::digest(serde_json_canonicalizer::to_vec(&json!([
        model.definition()["model"],
        model.specification()
    ]))?));
    let pin = json!({"digest": digest, "contract": model.replay_contract()});
    Ok((key, digest, pin))
}
/// Whether an installed model differs from the one that ran before.
async fn is_edited(store: &dyn Store, catalog: &Registry) -> Result<bool> {
    let pins = catalog
        .iter()
        .map(|model| pin(model).map(|(key, _, pin)| (key, pin)));
    let pins = pins.collect::<Result<BTreeMap<_, _>>>()?;
    let keys: Vec<_> = pins.keys().map(String::as_str).collect();
    let rows = store.lookup(PINS, &keys).await?;
    Ok(rows
        .iter()
        .any(|row| pins.get(&row.key) != Some(&row.value)))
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
    let mut limit = policy.limit();
    let (used, done) = loop {
        let (used, done) = Used::load(store, &installed, &mut batch, limit).await?;
        // Only the whole log tells whether somebody used an edited model.
        if done || !is_edited(store, catalog).await? {
            break (used, done);
        }
        batch = Commit::default();
        limit = None;
    };
    let missing = used.missing(&installed);
    let removed: ModelSet = missing.intersection(&policy.previous).cloned().collect();
    ensure!(removed.is_empty(), names(&removed));
    ensure!(!policy.strict || missing.is_empty(), names(&missing));
    let mut changed = vec![];
    for model in catalog.iter() {
        let (id, version) = (model.id(), model.version());
        let (key, digest, pin) = pin(model)?;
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
                // Only the form of the record is new.
                None if old["digest"] == digest => None,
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
        partial: !done,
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
        let found = match policy.limit() {
            None => Some(reactor.count_read_only().await?),
            Some(limit) => {
                let mut count = ReadOnlyCount::default();
                reactor.count_read_only_page(&mut count, limit).await?
            }
        };
        report.partial |= found.is_none();
        report.read_only = found.unwrap_or_default();
    }
    report.held = match policy.limit() {
        // The writes of a store that moved wait for the new server.
        _ if store.moved_to().is_some() => Default::default(),
        None => reactor.hold_unrunnable().await?,
        Some(_) => reactor.hold_at_start().await?,
    };
    Ok(report)
}

/// The versions of each document type that the history uses. Reads about this
/// many operations, and none if there are more. The next call goes on there.
pub async fn used_models(
    store: &dyn Store,
    limit: u32,
) -> Result<Option<BTreeMap<String, BTreeSet<u32>>>> {
    let record = store.get(USED, CURRENT).await?;
    let stored: Option<Used> = record.value.map(serde_json::from_value).transpose()?;
    let mut used = stored.unwrap_or_default();
    let before = used.clone();
    let done = used.read(store, Some(limit)).await?;
    if used != before {
        let mut batch = Commit::default();
        batch
            .guard(USED, CURRENT, record.revision)
            .put(USED, CURRENT, json!(used));
        match store.commit(batch).await {
            // Somebody else reads them too.
            Err(error) if error.is_conflict() => {}
            result => drop(result?),
        }
    }
    Ok(done.then_some(used.versions))
}

/// The rest of a check that ended at the limit of its [`ModelPolicy`], in pages.
#[derive(Default)]
pub struct ModelCheck {
    read: bool,
    count: ReadOnlyCount,
}
impl ModelCheck {
    /// Read about this many records. After the last page there is a report. It
    /// has no edited models, because the start found those.
    pub async fn page(&mut self, reactor: &Reactor, limit: u32) -> Result<Option<ModelReport>> {
        let store = reactor.store();
        let record = store.get(USED, CURRENT).await?;
        let value = record.value.map(serde_json::from_value).transpose()?;
        let mut used: Used = value.unwrap_or_default();
        if !self.read {
            let before = used.clone();
            self.read = used.read(store.as_ref(), Some(limit)).await?;
            if used != before {
                let mut batch = Commit::default();
                batch
                    .guard(USED, CURRENT, record.revision)
                    .put(USED, CURRENT, json!(used));
                store.commit(batch).await?;
            }
            if !self.read {
                return Ok(None);
            }
        }
        let missing = used.missing(&model_set(&reactor.registry()));
        let mut read_only = vec![];
        if !missing.is_empty() {
            let count = reactor.count_read_only_page(&mut self.count, limit.min(BESIDE));
            match count.await? {
                Some(found) => read_only = found,
                None => return Ok(None),
            }
        }
        Ok(Some(ModelReport {
            missing,
            read_only,
            ..Default::default()
        }))
    }
}
