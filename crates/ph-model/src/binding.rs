use super::{Model, ModelError, Registry, Result, Value};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

/// A binding describes one declaration. It remains valid if the package
/// grows a later version, and is independent of the chosen reducer host.
/// Use package pins separately to approve executable code.
#[derive(Debug, Clone, Serialize, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ModelVersion {
    /// The document type.
    pub id: String,
    /// The version of the model.
    pub version: u32,
    /// SHA-256 of the specification of this version as canonical JSON.
    pub specification_sha256: String,
}

impl ModelVersion {
    /// The binding of a model.
    pub fn of(model: &Model) -> Result<Self> {
        Self::for_spec(model.id(), model.version(), model.specification())
    }
    /// The binding of one version in a definition.
    pub fn from_definition(definition: &Value, version: u32) -> Result<Self> {
        let (id, spec) = find_spec(definition, version)?;
        Self::for_spec(id, version, spec)
    }
    fn for_spec(id: &str, version: u32, spec: &Value) -> Result<Self> {
        let bytes = serde_json_canonicalizer::to_vec(spec)
            .map_err(|e| ModelError::Invalid(e.to_string()))?;
        Ok(Self {
            id: id.to_owned(),
            version,
            specification_sha256: hex::encode(Sha256::digest(bytes)),
        })
    }
    /// Find the model. A model with another specification is an error.
    pub fn resolve<'a>(&self, registry: &'a Registry) -> Result<&'a Model> {
        let model = registry
            .get(&self.id, self.version)
            .ok_or_else(|| ModelError::Unavailable(format!("{} v{}", self.id, self.version)))?;
        if &Self::of(model)? != self {
            return Err(ModelError::Invalid(format!(
                "SpecificationMismatchError: {} v{}",
                self.id, self.version
            )));
        }
        Ok(model)
    }
}

fn find_spec(definition: &Value, version: u32) -> Result<(&str, &Value)> {
    let id = definition["model"]["documentType"]
        .as_str()
        .filter(|id| !id.trim().is_empty())
        .ok_or_else(|| ModelError::Invalid("missing document type".into()))?;
    let spec = definition["specifications"]
        .as_array()
        .and_then(|specs| {
            specs
                .iter()
                .find(|s| version > 0 && s["version"] == version)
        })
        .ok_or_else(|| ModelError::Invalid(format!("missing {id} v{version} specification")))?;
    Ok((id, spec))
}

/// Whether a text is a SHA-256 in lower case hexadecimal.
pub fn valid_digest(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
}

/// One version of a model with the digest of its whole definition.
#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ModelPin {
    /// The document type.
    pub id: String,
    /// The version of the model.
    pub version: u32,
    /// SHA-256 of the entire inspected definition encoded as canonical JSON.
    pub definition_sha256: String,
}

impl ModelPin {
    /// The pin of a model.
    pub fn new(model: &Model) -> Result<Self> {
        Self::from_definition(model.definition(), model.version())
    }
    /// Pin an inspected browser definition without invoking a reducer.
    pub fn from_definition(definition: &Value, version: u32) -> Result<Self> {
        let (id, _) = find_spec(definition, version)?;
        let bytes = serde_json_canonicalizer::to_vec(definition).map_err(|e| {
            ModelError::Invalid(format!("cannot canonicalize model definition: {e}"))
        })?;
        Ok(Self {
            id: id.to_owned(),
            version,
            definition_sha256: hex::encode(Sha256::digest(bytes)),
        })
    }

    /// Check the form of the pin. This does not compare it with a model.
    pub fn validate(&self) -> Result<()> {
        if self.id.trim().is_empty() || self.version == 0 || !valid_digest(&self.definition_sha256)
        {
            return Err(ModelError::Invalid(format!(
                "invalid model pin for {} v{}",
                self.id, self.version
            )));
        }
        Ok(())
    }
}
