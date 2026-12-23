//! Portable seeding for native applications and the browser worker.
use crate::{Client, Creation, DocumentKey, GLOBAL, LOCAL};
use anyhow::{Context, Result, ensure};
use ph_store::Commit;
use ph_system_models::{DRIVE, document_drive::ID};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::collections::BTreeMap;

/// A drive on another server.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RemoteDrive {
    /// The `/d/` link of the drive.
    pub url: String,
    /// Permit an `http://` address outside this computer.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub allow_insecure_http: bool,
}

/// Who a drive is for, as Connect shows it.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SharingType {
    /// Everybody.
    #[default]
    Public,
    /// Only the owner.
    Private,
    /// The people that the owner names.
    Shared,
}

/// How to derive the ID of a drive from the project folder.
#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(untagged)]
pub enum ProjectHash {
    /// `true` also uses the ID as the slug.
    Enabled(bool),
    /// Keep the slug.
    Id(IdOnly),
}
/// The word `id`.
#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum IdOnly {
    /// Derive only the ID.
    Id,
}

fn yes() -> bool {
    true
}

/// A drive that a program creates at its first start.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DriveDeclaration {
    /// The name in the address of the drive. One URL segment.
    pub slug: String,
    /// Use the drive with this ID if it exists. A new drive gets another ID.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    /// Derive the ID from the project folder. `true` also uses it as the slug,
    /// and `"id"` keeps the slug.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_hash: Option<ProjectHash>,
    /// The model of the drive, `powerhouse/reactor-drive` or
    /// `powerhouse/document-drive`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub document_type: Option<String>,
    /// The title. The default is the slug.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// An image file in the project, or its URL.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub icon: Option<String>,
    /// The ID of the editor that opens the drive.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub preferred_editor: Option<String>,
    /// Who the drive is for, as Connect shows it. It gives no permission.
    #[serde(default)]
    pub sharing_type: SharingType,
    /// Tell Connect to keep the drive in the browser.
    #[serde(default = "yes")]
    pub available_offline: bool,
    /// The `/d/` link of a drive on another server, instead of a new drive.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub remote: Option<RemoteDrive>,
}

impl DriveDeclaration {
    /// A new document drive with this slug.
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
    /// The document type of the drive.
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
    /// Create the drive if it does not exist, and add the result to the
    /// report.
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

/// What the seeding of drives did, by slug.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DriveReport {
    /// Drives that are new.
    pub created: Vec<String>,
    /// Drives that existed.
    pub existing: Vec<String>,
    /// Drives that were deleted here. Their slug is not used again.
    pub reserved: Vec<String>,
    /// The document ID of each drive.
    pub ids: BTreeMap<String, String>,
}
