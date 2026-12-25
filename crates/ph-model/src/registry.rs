use crate::{Model, ModelError, Result, Value, catch_host, json};
use std::collections::BTreeMap;

/// The models that a program can run.
#[derive(Debug, Default, Clone)]
pub struct Registry {
    order: Vec<(String, u32)>,
    families: BTreeMap<String, BTreeMap<u32, Model>>,
}

impl Registry {
    /// A registry without models.
    pub fn new() -> Self {
        Self::default()
    }

    /// Add a model. The same type and version twice is an error.
    pub fn register(&mut self, model: Model) -> Result<()> {
        let version = model.version();
        let id = model.id();
        if let Some((from, _)) = model.upgrade.as_ref()
            && (*from == 0 || from.checked_add(1) != Some(version))
        {
            return Err(ModelError::Invalid(format!(
                "invalid {id} upgrade from {from} to {version}"
            )));
        }
        let family = self.families.entry(id.to_owned()).or_default();
        if family.contains_key(&version) {
            return Err(ModelError::Invalid(format!(
                "duplicate {id} version {version}"
            )));
        }
        for other in family.values() {
            if other.definition()["model"] != model.definition()["model"] {
                return Err(ModelError::Invalid(format!(
                    "conflicting {id} family metadata"
                )));
            }
            for spec in model.definition()["specifications"]
                .as_array()
                .into_iter()
                .flatten()
            {
                if let Some(previous) = other.definition()["specifications"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .find(|prev| prev["version"] == spec["version"])
                    && previous != spec
                {
                    return Err(ModelError::Invalid(format!(
                        "conflicting {id} specification {}",
                        spec["version"]
                    )));
                }
            }
        }
        self.order.push((id.to_owned(), version));
        family.insert(version, model);
        Ok(())
    }

    /// Add several models, or none of them if one is wrong.
    pub fn register_all(&mut self, models: impl IntoIterator<Item = Model>) -> Result<()> {
        let mut draft = self.clone();
        for model in models {
            draft.register(model)?;
        }
        *self = draft;
        Ok(())
    }

    /// The model of a type and version.
    pub fn get(&self, id: &str, version: u32) -> Option<&Model> {
        self.families.get(id)?.get(&version)
    }

    /// The highest version of a type.
    pub fn latest(&self, id: &str) -> Option<&Model> {
        self.families
            .get(id)?
            .last_key_value()
            .map(|(_, model)| model)
    }

    /// Public discovery preserves the order of registration. Internal
    /// inventories and digests use `iter` for a reproducible sorted view.
    pub fn registered(&self) -> impl Iterator<Item = &Model> {
        self.order
            .iter()
            .filter_map(|(id, version)| self.get(id, *version))
    }

    /// All models.
    pub fn iter(&self) -> impl Iterator<Item = &Model> {
        self.families.values().flat_map(|family| family.values())
    }

    /// Check the full chain without invoking application code. A missing
    /// transition and a transition that throws have different replay rules.
    pub fn has_upgrade_path(&self, id: &str, from: u32, to: u32) -> bool {
        let Some(family) = self.families.get(id) else {
            return false;
        };
        from > 0
            && to >= from
            && family.contains_key(&from)
            && ((to - from) as usize) < family.len()
            && (from..to).all(|v| family.get(&(v + 1)).and_then(Model::upgrade_from) == Some(v))
    }

    /// Upgrade a state from one version to a later one.
    pub fn migrate(&self, id: &str, from: u32, to: u32, state: &Value) -> Result<Value> {
        let doc = json!({"header":{"documentType":id},"state":state,"initialState":state});
        let action = json!({
            "type":"UPGRADE_DOCUMENT", "scope":"document",
            "input":{"model":id,"fromVersion":from,"toVersion":to}
        });
        Ok(self.migrate_document(id, from, to, &doc, &action)?["state"].take())
    }

    /// Run the declared model transitions and stamp the current state after
    /// the final callback. The Reactor owns snapshot authorization and applies
    /// any explicit snapshot attached to the signed upgrade separately.
    pub fn migrate_document(
        &self,
        id: &str,
        from: u32,
        to: u32,
        document: &Value,
        action: &Value,
    ) -> Result<Value> {
        if from == 0 || to < from {
            return Err(ModelError::Invalid(format!(
                "unsupported {id} migration {from} to {to}"
            )));
        }
        let mut path = Vec::new();
        let mut target = to;
        let model = |version| {
            self.get(id, version)
                .ok_or_else(|| ModelError::Unavailable(format!("{id} v{version}")))
        };
        let source = model(from)?;
        // Two peers can both upgrade a document from the same version. The
        // second migration then gets the state of a later version.
        let present = document["state"]["document"]["version"].as_u64();
        if present.is_none_or(|version| version == u64::from(from)) {
            for scope in ["global", "local"] {
                source.validate_replayed(scope, &document["state"][scope])?;
            }
        }
        while target != from {
            let next = model(target)?;
            let (previous, migration) = next
                .upgrade
                .as_ref()
                .filter(|(previous, _)| *previous >= from && *previous < target)
                .ok_or_else(|| {
                    ModelError::Unavailable(format!("no {id} upgrade into v{target} from v{from}"))
                })?;
            path.push((next, migration));
            target = *previous;
        }
        let mut doc = document.clone();
        for (model, migration) in path.into_iter().rev() {
            let mut next = catch_host(|| migration(&doc, action))?;
            if !next.is_object()
                || !next["header"].is_object()
                || next["header"]["documentType"] != id
                || next["header"]["id"] != doc["header"]["id"]
                || next["header"]["branch"] != doc["header"]["branch"]
            {
                return Err(ModelError::Host("upgrade changed document identity".into()));
            }
            if let Some(protocols) = doc["header"].get("protocolVersions") {
                next["header"]["protocolVersions"] = protocols.clone();
            } else if let Some(header) = next["header"].as_object_mut() {
                header.remove("protocolVersions");
            }
            for bag in ["state", "initialState"] {
                if !next[bag].is_object()
                    || next[bag]["auth"] != doc[bag]["auth"]
                    || !matches!(next[bag]["document"], Value::Object(_) | Value::Null)
                {
                    return Err(ModelError::Host(format!(
                        "upgrade invalidated {bag} or changed authorization"
                    )));
                }
                for scope in ["global", "local"] {
                    model
                        .validate_replayed(scope, &next[bag][scope])
                        .map_err(|e| {
                            ModelError::Host(format!("invalid {bag} after upgrade: {e}"))
                        })?;
                }
            }
            doc = next;
        }
        if from != to {
            doc["state"]["document"]["version"] = json!(to);
        }
        Ok(doc)
    }
}

/// Compose one executable for each consecutive version. Like the TypeScript
/// family compiler, every returned module carries the entire definition.
pub fn family(models: impl IntoIterator<Item = Model>) -> Result<Vec<Model>> {
    let mut models = models.into_iter().collect::<Vec<_>>();
    let first = models
        .first()
        .ok_or_else(|| ModelError::Invalid("empty model family".into()))?;
    let mut prior = None;
    let mut registry = Registry::new();
    let mut definition = first.definition().clone();
    for model in &models {
        if model.id() != first.id()
            || model.upgrade_from() != prior
            || prior.is_some_and(|v: u32| v.checked_add(1) != Some(model.version()))
        {
            return Err(ModelError::Invalid(format!(
                "expected an ordered family with one upgrade per version at {} v{}",
                model.id(),
                model.version()
            )));
        }
        registry.register(model.clone())?;
        prior = Some(model.version());
    }
    for model in &models {
        for spec in model.definition()["specifications"]
            .as_array()
            .into_iter()
            .flatten()
        {
            if !models.iter().any(|m| spec["version"] == m.version()) {
                return Err(ModelError::Invalid(format!(
                    "missing executable {} v{}",
                    model.id(),
                    spec["version"]
                )));
            }
        }
    }
    definition["specifications"] =
        Value::Array(models.iter().map(|m| m.specification().clone()).collect());
    let definition = std::sync::Arc::new(definition);
    for (index, model) in models.iter_mut().enumerate() {
        model.definition = definition.clone();
        model.index = index;
    }
    Ok(models)
}
