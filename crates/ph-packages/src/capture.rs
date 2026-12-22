//! Describe the exact implementations supplied by a trusted local build.
//! This executes entrypoints. Only reviewed manifests go to production.
use crate::{Artifact, Binding, ModelPin, PackageManifest};
use ph_model::{Model, ModelError, Result, Value};
use std::path::Path;
#[derive(Clone, Debug, Default)]
pub struct Capture {
    pub name: String,
    pub runtime: String,
    pub path: String,
    pub selector: Option<String>,
    pub args: Vec<Value>,
    pub extra: Vec<String>,
}

fn pins(models: Vec<Model>) -> Result<Vec<ModelPin>> {
    if models.is_empty() {
        return Err(ModelError::Invalid("expected a code-first model".into()));
    }
    models.iter().map(ModelPin::new).collect()
}
impl Capture {
    pub fn build(self, root: &Path) -> Result<PackageManifest> {
        let Self {
            name,
            runtime,
            path,
            selector,
            args,
            extra,
        } = self;
        let mut manifest = PackageManifest::new(name);
        manifest.artifacts.push(Artifact::capture(root, &path)?);
        for file in extra {
            manifest.artifacts.push(Artifact::capture(root, &file)?);
        }
        if !args.is_empty() && (runtime != "node" || selector.as_deref().is_none_or(str::is_empty))
        {
            return Err(ModelError::Invalid(
                "arguments require a named Node factory".into(),
            ));
        }
        let source = |file: &str| {
            std::fs::read(root.join(file)).map_err(|e| ModelError::Unavailable(e.to_string()))
        };
        let binding = match runtime.as_str() {
            "node" => {
                let export = selector.unwrap_or_default();
                let project_root = root
                    .canonicalize()
                    .map_err(|e| ModelError::Unavailable(e.to_string()))?;
                let options = ph_model_js::NodeOptions {
                    approved_sources: Some(
                        manifest
                            .artifacts
                            .iter()
                            .map(|a| project_root.join(&a.path))
                            .collect(),
                    ),
                    project_root,
                    ..Default::default()
                };
                let provides = pins(options.load_with(&format!("./{path}"), &export, &args)?)?;
                Binding::Node {
                    path,
                    export,
                    args,
                    provides,
                }
            }
            "wasm" => {
                let bytes = source(&path)?;
                let models = if let Some(file) = &selector {
                    manifest.artifacts.push(Artifact::capture(root, file)?);
                    vec![ph_model_wasm::load(
                        &bytes,
                        serde_json::from_slice(&source(file)?)
                            .map_err(|e| ModelError::Invalid(e.to_string()))?,
                    )?]
                } else {
                    ph_model_wasm::load_all(&bytes)?
                };
                Binding::Wasm {
                    path,
                    definition: selector,
                    provides: pins(models)?,
                }
            }
            #[cfg(feature = "quickjs")]
            "quickjs" => {
                let data = source(&path)?;
                let bundle =
                    std::str::from_utf8(&data).map_err(|e| ModelError::Invalid(e.to_string()))?;
                let provides = pins(ph_model_js::load_bundle(bundle)?)?;
                Binding::QuickJs { path, provides }
            }
            _ => {
                return Err(ModelError::Unavailable(format!(
                    "unavailable model host: {runtime}"
                )));
            }
        };
        manifest.models.push(binding);
        Ok(manifest)
    }
}
