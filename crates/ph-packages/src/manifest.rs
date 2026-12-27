//! Shape of a locally approved deployment manifest. The manifest itself is a
//! trust root provided by the operator, never discovered from a peer.
pub use ph_model::ModelPin;
use ph_model::Value;
pub(crate) use ph_model::valid_digest;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

pub fn sha256(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Artifact {
    pub path: String,
    pub sha256: String,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(tag = "runtime", rename_all = "lowercase", deny_unknown_fields)]
pub enum Binding {
    Node {
        path: String,
        #[serde(default)]
        export: String,
        /// Positional JSON arguments to a named package factory.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        args: Vec<Value>,
        provides: Vec<ModelPin>,
    },
    Wasm {
        path: String,
        /// An optional separately pinned definition for a schema-only guest.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        definition: Option<String>,
        provides: Vec<ModelPin>,
    },
    QuickJs {
        path: String,
        provides: Vec<ModelPin>,
    },
    Native {
        factory: String,
        provides: Vec<ModelPin>,
    },
}

impl Binding {
    pub fn provides(&self) -> &[ModelPin] {
        match self {
            Self::Node { provides, .. }
            | Self::Wasm { provides, .. }
            | Self::QuickJs { provides, .. }
            | Self::Native { provides, .. } => provides,
        }
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ExtensionEntry {
    pub kind: String,
    pub path: String,
    pub export: String,
    #[serde(default)]
    pub options: Value,
}

/// Where the code of a bundle can run.
#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum Runs {
    /// In an isolate of a Worker, and in Node.
    Isolate,
    /// Only in Node.
    Node,
}

/// What the bundler knows about one file with code.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Bundle {
    pub runs: Runs,
    /// The modules of Node that the code imports, without `node:`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub node: Vec<String>,
}

/// A part of a published package that its manifest leaves out.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct MissingPart {
    /// For example `processors` or `piece @team/mail`.
    pub part: String,
    pub reason: String,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PackageManifest {
    pub format_version: u32,
    pub host_api: u32,
    pub name: String,
    /// Format 2 pins every entry under node_modules and disables parent lookup.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_tree: Option<crate::NodeTree>,
    #[serde(default)]
    pub artifacts: Vec<Artifact>,
    #[serde(default)]
    pub requires: Vec<ModelPin>,
    #[serde(default)]
    pub models: Vec<Binding>,
    #[serde(default)]
    pub extensions: Vec<ExtensionEntry>,
    /// The files that `ph-rs package bundle` made, by their paths.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub bundles: BTreeMap<String, Bundle>,
    /// What the published package also has, and this host could not load.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub missing: Vec<MissingPart>,
}

impl PackageManifest {
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            format_version: 1,
            host_api: 1,
            node_tree: None,
            name: name.into(),
            artifacts: vec![],
            requires: vec![],
            models: vec![],
            extensions: vec![],
            bundles: BTreeMap::new(),
            missing: vec![],
        }
    }
    /// The parts that only a server with Node can run, with the reason. With a
    /// `companion`, these are the ones that it does not run either. A server
    /// must still look for itself when it starts the code.
    pub fn needs_node(&self, companion: bool) -> Vec<String> {
        let models = self.models.iter().filter_map(|binding| match binding {
            Binding::Node { path, .. } if !companion => {
                Some(format!("the models in {path} need Node"))
            }
            _ => None,
        });
        let entries = self.extensions.iter().filter_map(|entry| {
            let part = format!("the {} {}", entry.kind, entry.export);
            if entry.kind == "plugin" {
                return Some(format!("{part} needs a process of Node, like each plugin"));
            }
            if entry.options["database"] == "memory" {
                return Some(format!("{part} needs a database for its tables"));
            }
            let bundle = self.bundles.get(&entry.path)?;
            (bundle.runs == Runs::Node && !companion)
                .then(|| format!("{part} needs Node ({})", bundle.node.join(", ")))
        });
        models.chain(entries).collect()
    }
    /// What a person can do about [`PackageManifest::needs_node`] without a
    /// companion. None if nothing helps.
    pub fn node_advice(&self) -> Option<String> {
        if !self.needs_node(true).is_empty() {
            return None;
        }
        let companion = "Set extensions.companion to true, and a companion with Node runs this";
        let models = self.models.iter();
        let bundle = models
            .into_iter()
            .any(|binding| matches!(binding, Binding::Node { .. }));
        Some(match bundle {
            true => format!("{companion}. {}", crate::remote::BUNDLE),
            false => companion.into(),
        })
    }
}
