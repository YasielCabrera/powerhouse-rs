use super::Config;
use anyhow::{Context, Result, anyhow};
use ph_model::{Model, Registry};
use ph_packages::{
    NotYet, PackageFiles, PackageLoader, Prepared, Starting, VerifiedPackage, verify_to_start,
};
use ph_sdk::{ModelReport, reactor::ReadOnlyModel};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

/// The IDs of the models of [`examples`], also for a program without them.
const EXAMPLES: [&str; 4] = ["lab/drive", "lab/sprint", "lab/points-ledger", "lab/files"];

pub type Packages = Vec<Arc<VerifiedPackage>>;
pub struct Catalog {
    pub registry: Registry,
    pub packages: Packages,
    /// Drop these after all parts of the packages have started. Until then
    /// they share the check of their files.
    pub starting: Vec<Starting>,
    /// The packages that this start runs without.
    pub aside: Vec<Aside>,
    /// The ones of them that the host brought, and that another try can start.
    pub later: Packages,
    /// A package that cannot start joins `aside`, and is not an error.
    pub lenient: bool,
    /// Where the server keeps uploaded packages. See [`crate::Models`].
    pub files: Option<Arc<dyn PackageFiles>>,
    pub companion: bool,
}
/// A package that was installed, and that this start cannot use. Its documents
/// are read only.
#[derive(Debug)]
pub struct Aside {
    pub package: String,
    pub reason: anyhow::Error,
}
impl std::fmt::Display for Aside {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let Self { package, reason } = self;
        write!(f, "the package {package} is set aside: {reason:#}")?;
        match reason.is::<NotYet>() {
            true => f.write_str(". The server tries it again"),
            false => Ok(()),
        }
    }
}
/// Resolve dependencies from approved manifests only. Once an implementation
/// of a model is explicitly requested, never substitute a bundled example.
pub fn load_packages(
    config: &Config,
    registry: Registry,
    loader: &PackageLoader,
) -> Result<Catalog> {
    load(config, registry, vec![], None, loader)
}
/// A package, and the models that another computer runs for it.
pub(crate) type Ready = (Arc<VerifiedPackage>, Result<Prepared>);
/// `packages` are the ones that the host has read already. A package that does
/// not fit is an error, or joins `aside` if the host has this list.
pub(crate) fn load(
    config: &Config,
    mut registry: Registry,
    mut packages: Vec<Ready>,
    mut aside: Option<Vec<Aside>>,
    loader: &PackageLoader,
) -> Result<Catalog> {
    let mut refuse = |package: &str, reason: anyhow::Error| match &mut aside {
        Some(aside) => {
            aside.push(Aside {
                package: package.into(),
                reason,
            });
            Ok(())
        }
        None => Err(reason),
    };
    let mut starting = vec![];
    let mut remaining = BTreeMap::new();
    let mut owned = BTreeSet::new();
    let development = config.development.iter().map(|d| &d.manifest);
    for path in config.packages.iter().chain(development) {
        let (package, checked) = verify_to_start(path)
            .with_context(|| format!("could not approve {}", path.display()))?;
        starting.push(checked);
        packages.push((Arc::new(package), Ok(Prepared::default())));
    }
    for (package, prepared) in packages {
        let name = package.name.clone();
        if remaining.contains_key(&name) {
            refuse(
                &name,
                anyhow!("the packages of this start contain {name} twice"),
            )?;
            continue;
        }
        for pin in package.models() {
            owned.insert(pin.id.clone());
        }
        remaining.insert(name, (package, prepared));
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
        defaults.extend(examples()?.0);
    }
    if config.examples {
        defaults.extend(examples()?.1);
    }
    for model in defaults {
        if registry.latest(model.id()).is_none() && !owned.contains(model.id()) {
            registry.register(model)?;
        }
    }
    let mut packages = vec![];
    let mut later = vec![];
    while !remaining.is_empty() {
        let next = remaining.iter().find(|(_, (p, _))| {
            p.requires()
                .iter()
                .all(|m| registry.get(&m.id, m.version).is_some())
        });
        let Some(key) = next.map(|(name, _)| name.clone()) else {
            for (name, (package, _)) in &remaining {
                // It can need the models of one that comes later.
                if !later.is_empty() {
                    later.push(package.clone());
                }
                let names = remaining.keys();
                refuse(
                    name,
                    anyhow!("unresolved or circular package dependencies: {names:?}"),
                )?;
            }
            break;
        };
        let (package, prepared) = remaining.remove(&key).unwrap();
        let installed = prepared.and_then(|prepared| {
            // The registry stays as it was after an error.
            Ok(loader.install_prepared(&mut registry, &package, prepared)?)
        });
        match installed {
            Ok(_) => packages.push(package),
            Err(error) => {
                if error.is::<NotYet>() {
                    later.push(package);
                }
                refuse(&key, error)?;
            }
        }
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
        lenient: aside.is_some(),
        aside: aside.unwrap_or_default(),
        later,
        files: None,
        companion: false,
    })
}

/// The example of a drive, and the other ones.
#[cfg(feature = "examples")]
fn examples() -> Result<(Vec<Model>, Vec<Model>)> {
    let others = [
        ph_examples::sprint()?,
        ph_examples::ledger()?,
        ph_examples::files::model()?,
    ];
    Ok((vec![ph_examples::drive()?], others.into()))
}
#[cfg(not(feature = "examples"))]
fn examples() -> Result<(Vec<Model>, Vec<Model>)> {
    anyhow::bail!("this program has no example models. Set node.examples to false")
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

#[cfg(all(test, feature = "examples"))]
mod tests {
    #[test]
    fn the_names_of_the_examples_are_known_without_them() -> anyhow::Result<()> {
        let (drive, others) = super::examples()?;
        let ids: Vec<_> = drive.iter().chain(&others).map(|m| m.id()).collect();
        assert_eq!(ids, super::EXAMPLES);
        Ok(())
    }
}
