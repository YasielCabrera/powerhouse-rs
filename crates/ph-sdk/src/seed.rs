//! Portable seeding for native applications and the browser worker.
use crate::{Client, Creation, DocumentKey, GLOBAL, LOCAL};
use anyhow::{Context, Result, ensure};
use ph_store::Commit;
use ph_system_models::{DRIVE, document_drive::ID};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::collections::BTreeMap;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RemoteDrive {
    pub url: String,
    /// Permit an `http://` address outside this computer.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub allow_insecure_http: bool,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SharingType {
    #[default]
    Public,
    Private,
    Shared,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(untagged)]
pub enum ProjectHash {
    Enabled(bool),
    Id(IdOnly),
}
#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum IdOnly {
    Id,
}

fn yes() -> bool {
    true
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DriveDeclaration {
    pub slug: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_hash: Option<ProjectHash>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub document_type: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub icon: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub preferred_editor: Option<String>,
    #[serde(default)]
    pub sharing_type: SharingType,
    #[serde(default = "yes")]
    pub available_offline: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub remote: Option<RemoteDrive>,
}

impl DriveDeclaration {
    pub fn new(slug: impl Into<String>) -> Self {
        Self {
            slug: slug.into(),
            id: None,
            project_hash: None,
            document_type: None,
            name: None,
            icon: None,
            preferred_editor: None,
            sharing_type: SharingType::Public,
            available_offline: true,
            remote: None,
        }
    }
    pub fn model(&self) -> &str {
        self.document_type.as_deref().unwrap_or(ID)
    }

    /// Browser defaults are one-time offers. Remember a successful seed
    /// even after the user deletes that drive or changes its slug.
    pub async fn seed_once(&self, client: &Client) -> Result<()> {
        const NS: &str = "connect.seeded-drives";
        ensure!(self.remote.is_none(), "a remote is not a local drive");
        let store = client.reactor().store();
        let logical_id = self.id.as_deref().unwrap_or(&self.slug);
        ph_wire::validate_name(logical_id)?;
        let existing = store.get(NS, logical_id).await?;
        if existing.value.is_some() {
            return Ok(());
        }
        let mut report = DriveReport::default();
        self.seed(client, &mut report).await?;
        let mut commit = Commit::default();
        commit
            .guard(NS, logical_id, existing.revision)
            .put(NS, logical_id, json!(true));
        store.commit(commit).await?;
        Ok(())
    }
    pub async fn seed(&self, client: &Client, report: &mut DriveReport) -> Result<()> {
        if self.remote.is_some() {
            return Ok(());
        }
        ph_wire::validate_name(&self.slug)?;
        ensure!(matches!(self.model(), ID | DRIVE), "invalid seed model");
        ensure!(
            self.project_hash.is_none(),
            "resolve the project root before seeding"
        );
        let name = self.name.as_deref().unwrap_or(&self.slug);
        // A declared id is a lookup hint. Signature v2 derives all fresh
        // document identifiers from their signed creation material.
        for candidate in std::iter::once(&self.slug).chain(self.id.iter()) {
            let key = DocumentKey::main(candidate);
            if let Some(doc) = client.read().get_scopes(&key, None, true).await? {
                if doc.deleted() {
                    if candidate == &self.slug {
                        report.reserved.push(self.slug.clone());
                        return Ok(());
                    }
                    continue;
                }
                ensure!(
                    matches!(doc.header.document_type.as_str(), ID | DRIVE),
                    "drive slug {} belongs to another document",
                    self.slug
                );
                report.ids.insert(self.slug.clone(), doc.header.id);
                report.existing.push(self.slug.clone());
                return Ok(());
            }
        }
        let registry = client.reactor().registry();
        let model = registry
            .latest(self.model())
            .with_context(|| format!("missing drive model {}", self.model()))?;
        let mut snapshot = Creation::shared_snapshot(model);
        snapshot[LOCAL] = model.initial(LOCAL).clone();
        snapshot[GLOBAL]["name"] = json!(name);
        if let Some(icon) = &self.icon {
            snapshot[GLOBAL]["icon"] = json!(icon);
        }
        snapshot[LOCAL]["sharingType"] = json!(self.sharing_type);
        snapshot[LOCAL]["availableOffline"] = json!(self.available_offline);
        let creation = Creation {
            name: name.into(),
            slug: self.slug.clone(),
            meta: self
                .preferred_editor
                .as_ref()
                .map(|name| json!({"preferredEditor":name})),
            initial_state: Some(snapshot),
            ..Default::default()
        };
        let doc = client
            .create(self.model(), creation)
            .await?
            .document()
            .await?;
        report.created.push(self.slug.clone());
        report.ids.insert(self.slug.clone(), doc.header.id);
        Ok(())
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DriveReport {
    pub created: Vec<String>,
    pub existing: Vec<String>,
    pub reserved: Vec<String>,
    pub ids: BTreeMap<String, String>,
}
