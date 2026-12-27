//! Models that need Node, on a server that has a companion for them.
use crate::{Binding, PackageLoader, VerifiedPackage};
use async_trait::async_trait;
use ph_model::{Model, Value};
use ph_model_js::NodeOptions;
use std::{collections::BTreeMap, sync::Arc};

/// The export of a package that has models.
#[derive(Clone, Debug)]
pub struct ModelExport {
    pub path: String,
    pub export: String,
    pub args: Vec<Value>,
}

/// Runs models on another computer.
#[async_trait]
pub trait RemoteModels: Send + Sync {
    /// What this server knows about the models of an export is enough for a
    /// start. Otherwise this asks the other computer, or fails with [`NotYet`]
    /// if that has to wait.
    async fn models(
        &self,
        package: &Arc<VerifiedPackage>,
        export: ModelExport,
        options: NodeOptions,
    ) -> anyhow::Result<Vec<Model>>;
}

/// The server does not know the models of this package yet. A later try can
/// succeed.
#[derive(Debug)]
pub struct NotYet(pub String);
impl std::fmt::Display for NotYet {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for NotYet {}

/// Who runs the models that need Node if this server has no Node.
#[derive(Clone, Default)]
pub enum ModelCompanion {
    /// The operator did not ask for one.
    #[default]
    Off,
    /// The operator asked for one, and the deployment does not have it.
    Missing,
    On(Arc<dyn RemoteModels>),
}
impl ModelCompanion {
    /// What a person can do for these models.
    pub(crate) fn advice(&self) -> String {
        let companion = match self {
            Self::Missing => {
                "The setting extensions.companion is true, but the deployment has no companion. See the companion in docs/worker.md"
            }
            Self::Off | Self::On(_) => {
                "Set extensions.companion to true, and they run in a companion with Node"
            }
        };
        format!("{companion}. {BUNDLE}")
    }
}
pub(crate) const BUNDLE: &str =
    "The other way is to bundle them for QuickJS with `ph-rs package bundle --models`";

/// The models of a package that another computer runs, by the place of their
/// binding.
#[derive(Default)]
pub struct Prepared(pub(crate) BTreeMap<usize, Vec<Model>>);

impl PackageLoader {
    /// Get what [`PackageLoader::install_prepared`] needs and cannot wait for.
    pub async fn prepare(&self, package: &Arc<VerifiedPackage>) -> anyhow::Result<Prepared> {
        let mut prepared = Prepared::default();
        let ModelCompanion::On(remote) = &self.companion else {
            return Ok(prepared);
        };
        if self.node.is_some() {
            return Ok(prepared);
        }
        for (index, binding) in package.bindings().iter().enumerate() {
            let Binding::Node {
                path, export, args, ..
            } = binding
            else {
                continue;
            };
            let mut options = NodeOptions::default();
            self.limits.of(&package.name).node(&mut options);
            let export = ModelExport {
                path: path.clone(),
                export: export.clone(),
                args: args.clone(),
            };
            let models = remote.models(package, export, options).await?;
            prepared.0.insert(index, models);
        }
        Ok(prepared)
    }
}
