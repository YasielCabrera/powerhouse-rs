use super::Config;
use anyhow::{Context, Result, ensure};
use ph_model::Registry;
use ph_packages::{PackageLoader, VerifiedPackage, verify};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

pub type Packages = Vec<Arc<VerifiedPackage>>;
pub struct Catalog {
    pub registry: Registry,
    pub packages: Packages,
}
/// Resolve dependencies from approved manifests only. Once an implementation
/// of a model is explicitly requested, never substitute a bundled example.
pub fn load_packages(
    config: &Config,
    mut registry: Registry,
    loader: &PackageLoader,
) -> Result<Catalog> {
    let mut remaining = BTreeMap::new();
    let mut owned = BTreeSet::new();
    for path in &config.packages {
        let package =
            verify(path).with_context(|| format!("could not approve {}", path.display()))?;
        for pin in package.models() {
            owned.insert(pin.id.clone());
        }
        ensure!(
            remaining.insert(package.name.clone(), package).is_none(),
            "duplicate package name"
        );
    }
    let mut defaults = vec![];
    if config.system_models {
        defaults.extend([ph_system_models::drive()?, ph_system_models::group()?]);
    }
    if config.document_drive {
        defaults.push(ph_system_models::document_drive::model()?);
    } else if config.examples
        && !owned.contains(ph_system_models::document_drive::ID)
        && registry
            .latest(ph_system_models::document_drive::ID)
            .is_none()
    {
        // Only one model can own the public DocumentDrive GraphQL name.
        defaults.push(ph_examples::drive()?);
    }
    if config.examples {
        defaults.extend([
            ph_examples::sprint()?,
            ph_examples::ledger()?,
            ph_examples::files::model()?,
        ]);
    }
    for model in defaults {
        if registry.latest(model.id()).is_none() && !owned.contains(model.id()) {
            registry.register(model)?;
        }
    }
    let mut packages = vec![];
    while !remaining.is_empty() {
        let key = remaining
            .iter()
            .find(|(_, p)| {
                p.requires()
                    .iter()
                    .all(|m| registry.get(&m.id, m.version).is_some())
            })
            .map(|(name, _)| name.clone())
            .with_context(|| {
                format!(
                    "unresolved or circular package dependencies: {:?}",
                    remaining.keys()
                )
            })?;
        let package = remaining.remove(&key).unwrap();
        loader.install_verified(&mut registry, &package)?;
        packages.push(Arc::new(package));
    }
    Ok(Catalog { registry, packages })
}
