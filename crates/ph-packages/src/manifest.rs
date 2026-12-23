//! Shape of a locally approved deployment manifest. The manifest itself is a
//! trust root provided by the operator, never discovered from a peer.
pub use ph_model::ModelPin;
use ph_model::Value;
pub(crate) use ph_model::valid_digest;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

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
            missing: vec![],
        }
    }
}
