use super::Config;
use anyhow::{Context, Result, ensure};
use ph_model::{Model, Registry};
use ph_packages::{PackageLoader, Starting, VerifiedPackage, verify_to_start};
use ph_sdk::{ModelReport, reactor::ReadOnlyModel};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

const EXAMPLES: [&str; 4] = [
    ph_examples::DRIVE,
    ph_examples::SPRINT,
    ph_examples::LEDGER,
    ph_examples::files::ID,
];

pub type Packages = Vec<Arc<VerifiedPackage>>;
pub struct Catalog {
    pub registry: Registry,
    pub packages: Packages,
    /// Drop these after all parts of the packages have started. Until then
    /// they share the check of their files.
    pub starting: Vec<Starting>,
}
/// Resolve dependencies from approved manifests only. Once an implementation
/// of a model is explicitly requested, never substitute a bundled example.
pub fn load_packages(
    config: &Config,
    mut registry: Registry,
    loader: &PackageLoader,
) -> Result<Catalog> {
    let mut starting = vec![];
    let mut remaining = BTreeMap::new();
    let mut owned = BTreeSet::new();
    let development = config.development.iter().map(|d| &d.manifest);
    for path in config.packages.iter().chain(development) {
        let (package, checked) = verify_to_start(path)
            .with_context(|| format!("could not approve {}", path.display()))?;
        starting.push(checked);
        for pin in package.models() {
            owned.insert(pin.id.clone());
        }
        let name = package.name.clone();
        ensure!(
            remaining.insert(name.clone(), package).is_none(),
            "the packages of this start contain {name} twice"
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
    if config.system_models {
        // Last, so that a package keeps a name which it had before.
        for model in ph_system_models::workflows()? {
            let name = |model: &Model| model.definition()["model"]["graphQLName"].clone();
            let taken = registry.iter().find(|other| name(other) == name(&model));
            match taken.map(|other| other.id().to_owned()) {
                None => registry.register(model)?,
                Some(other) if other == model.id() => {}
                Some(other) => tracing::warn!(
                    "{} is not available, because {other} has its GraphQL name",
                    model.id()
                ),
            }
        }
    }
    Ok(Catalog {
        registry,
        packages,
        starting,
    })
}

pub(crate) fn log_changes(report: &ModelReport) {
    for change in &report.changed {
        let (model, version) = (&change.document_type, change.version);
        if change.effects.is_empty() {
            tracing::info!(
                "the definition of {model} v{version} changed without effect on stored documents"
            );
        } else {
            tracing::warn!(
                "{model} v{version} changed without a new version, and a replay can now give other results: {}. Release such a change as a new version",
                change.effects.join(", ")
            );
        }
    }
}

/// Startup continues without these models, so the log must name each one.
pub(crate) fn log_missing(report: &ModelReport, examples: bool) {
    for model in &report.read_only {
        let example = EXAMPLES.contains(&model.document_type.as_str()) && !examples;
        let hint = if example {
            "It is an example model. Start with --examples, or set node.examples to true"
        } else {
            "Install a package that contains it"
        };
        tracing::warn!(
            documents = model.documents,
            "ModelUnavailable: {model}. Its documents are read only. {hint}"
        );
    }
    for (id, version) in &report.missing {
        let counted = |m: &ReadOnlyModel| m.document_type == *id && m.version == *version;
        if !report.read_only.iter().any(counted) {
            tracing::warn!(
                "ModelUnavailable: {id} v{version}. History uses it, but no live document has this version. An edit that needs a full replay of such history is refused"
            );
        }
    }
    if report.held > 0 {
        tracing::warn!(
            writes = report.held,
            "accepted writes wait for a missing model. They run at the first start that has it"
        );
    }
}
