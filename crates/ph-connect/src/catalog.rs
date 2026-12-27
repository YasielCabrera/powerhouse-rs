//! A site may be used offline or with a different node. Only compare
//! declarations also present on the serving node. Exact family pins remain
//! in the release for auditing. Version pins let the two hosts add versions
//! independently without misclassifying that as a change to shared history.
use anyhow::{Result, ensure};
use ph_model::{ModelPin, ModelVersion, Registry, valid_digest};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

pub const CATALOG: &str = "powerhouse.models.json";

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Catalog {
    pub format_version: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replay_fingerprint: Option<String>,
    pub models: Vec<ModelPin>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub specifications: Vec<ModelVersion>,
    #[serde(default)]
    pub packages: Vec<Value>,
}

impl Catalog {
    #[cfg_attr(not(feature = "bundle"), allow(dead_code))]
    pub(crate) fn read(input: &[u8]) -> Result<Self> {
        let v: Self = serde_json::from_slice(input)?;
        ensure!(
            matches!(v.format_version, 1 | 2),
            "unsupported Connect inventory version"
        );
        let mut seen = BTreeSet::new();
        for pin in &v.models {
            pin.validate()?;
            ensure!(
                seen.insert((&pin.id, pin.version)),
                "duplicate browser model {} v{}",
                pin.id,
                pin.version
            );
        }
        if v.format_version == 1 {
            ensure!(
                v.specifications.is_empty(),
                "unexpected browser specification hashes"
            );
        } else {
            for spec in &v.specifications {
                ensure!(
                    seen.remove(&(&spec.id, spec.version))
                        && valid_digest(&spec.specification_sha256),
                    "unexpected browser specification {} v{}",
                    spec.id,
                    spec.version
                );
            }
            ensure!(seen.is_empty(), "missing browser specification hashes");
        }
        Ok(v)
    }

    /// Whether a site with this inventory can work with a server that has these
    /// models and this replay fingerprint.
    pub fn fits(&self, registry: &Registry, replay: &str) -> Result<()> {
        if let Some(browser) = &self.replay_fingerprint {
            ensure!(
                browser == replay,
                "Connect and Switchboard disagree on replay settings (browser={browser:?}, server={replay:?})"
            );
        }
        self.check(registry)
    }

    /// Called during startup and before atomically publishing package changes.
    /// This checks declarations. Executable equivalence needs behavior cases.
    pub fn check(&self, registry: &Registry) -> Result<()> {
        let specs: BTreeMap<_, _> = self
            .specifications
            .iter()
            .map(|spec| ((&spec.id, spec.version), spec))
            .collect();
        for pin in &self.models {
            let Some(model) = registry.get(&pin.id, pin.version) else {
                continue;
            };
            let matches = match specs.get(&(&pin.id, pin.version)) {
                Some(spec) => &ModelVersion::of(model)? == *spec,
                None => &ModelPin::new(model)? == pin,
            };
            ensure!(
                matches,
                "Connect and Switchboard disagree on {} v{}",
                pin.id,
                pin.version
            );
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ph_model::{ModelBuilder, ModelType};
    #[derive(Serialize, Deserialize, ModelType)]
    struct Sample {
        text: String,
    }
    #[test]
    fn reject_ambiguous_or_drifted_versions_and_allow_additional_hosts() -> Result<()> {
        let mut registry = Registry::new();
        let model = ModelBuilder::new(
            "test/sample",
            "Sample",
            1,
            Sample {
                text: String::new(),
            },
        )
        .global::<Sample>("content", "setText", |state, input, _| {
            *state = input;
            Ok(())
        })
        .build()?;
        let pin = ModelPin::new(&model)?;
        let spec = ModelVersion::of(&model)?;
        let mut inventory = Catalog {
            format_version: 2,
            replay_fingerprint: None,
            models: vec![pin],
            specifications: vec![spec],
            packages: vec![],
        };
        let decode = |c: &Catalog| Catalog::read(&serde_json::to_vec(c)?);
        decode(&inventory)?.check(&registry)?;
        registry.register(model)?;
        decode(&inventory)?.check(&registry)?;
        inventory.models[0].definition_sha256 = "b".repeat(64);
        decode(&inventory)?.check(&registry)?;
        inventory.specifications[0].specification_sha256 = "a".repeat(64);
        assert!(decode(&inventory)?.check(&registry).is_err());
        inventory.specifications.clear();
        assert!(decode(&inventory).is_err());
        inventory.format_version = 1;
        assert!(decode(&inventory)?.check(&registry).is_err());
        inventory.models.push(inventory.models[0].clone());
        assert!(decode(&inventory).is_err());
        Ok(())
    }
}
