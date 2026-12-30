use crate::{Apart, EdgeChange};
use anyhow::{Context, Result, bail, ensure};
use ph_model::{Model, Registry};
use ph_signing::Identity;
use ph_wire::{
    AUTH, Action, DOCUMENT, DocumentKey, GLOBAL, LOCAL, Operation, check_genesis, document_id,
    protocols, validate_name,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::BTreeMap;

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct Creation {
    pub name: String,
    pub slug: String,
    pub branch: String,
    pub meta: Option<Value>,
    /// A complete state bag for imports or duplication. The reactor validates
    /// it against the selected code-first definition before committing it.
    pub initial_state: Option<Value>,
}

pub struct Created {
    pub key: DocumentKey,
    pub actions: Vec<Action>,
}

fn defaults(model: &Model) -> Value {
    json!({
        "document":{"version":model.version(),"hash":{"algorithm":"sha1","encoding":"base64"}},
        "auth":ph_policy::default_auth(),
        "global": model.initial(GLOBAL), "local": model.initial(LOCAL),
    })
}

// A referenced group can be shared for authorization without granting
// its local scope. Only send what is needed to reconstruct a fresh group.
// An explicit import must retain every byte of its supplied state.
fn initial_snapshot(model: &Model) -> Value {
    if model.id() == ph_policy::GROUP_DOCUMENT_TYPE {
        return Creation::shared_snapshot(model);
    }
    defaults(model)
}

impl Creation {
    /// Include the shared defaults required by a TypeScript read model
    /// while keeping local state out of the immutable wire snapshot.
    pub fn shared_snapshot(model: &Model) -> Value {
        let mut state = defaults(model);
        if let Some(fields) = state.as_object_mut() {
            fields.remove(LOCAL);
        }
        state
    }

    pub fn prepare(self, model: &Model, identity: &Identity) -> Result<Created> {
        let mut draft = self.unsigned(model, identity.public_jwk())?;
        for action in &mut draft.actions {
            identity.sign_for(&draft.key.document_id, &draft.key.branch, action, "")?;
        }
        Ok(draft)
    }

    pub(crate) fn unsigned(self, model: &Model, public_key: Value) -> Result<Created> {
        let mut create = Action::scoped(DOCUMENT, "CREATE_DOCUMENT", Value::Null);
        let nonce = uuid::Uuid::new_v4().to_string();
        let id = document_id(model.id(), &create.timestamp_utc_ms, &nonce, &protocols())?;
        let branch = if self.branch.is_empty() {
            "main".to_string()
        } else {
            self.branch
        };
        let key = DocumentKey::new(&id, &branch);
        key.validate()?;
        create.input = json!({
            "model":model.id(),"version":0,"documentId":id,"branch":branch,"name":self.name,
            "slug":self.slug,"meta":self.meta.unwrap_or_else(||json!({})),"protocolVersions":protocols(),
            "signing":{"nonce":nonce,"publicKey":public_key,"signature":id,
                "documentType":model.id(),"createdAtUtcIso":create.timestamp_utc_ms}
        });
        let mut upgrade = Action::scoped(
            DOCUMENT,
            "UPGRADE_DOCUMENT",
            json!({"documentId":id, "model":model.id(),"fromVersion":0,"toVersion":model.version()}),
        );
        // `json!` would copy it, and it can be large.
        let state = self.initial_state;
        upgrade.input["initialState"] = state.unwrap_or_else(|| initial_snapshot(model));
        upgrade
            .timestamp_utc_ms
            .clone_from(&create.timestamp_utc_ms);
        Ok(Created {
            key,
            actions: vec![create, upgrade],
        })
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct Edge {
    pub source_id: String,
    pub target_id: String,
    pub relationship_type: String,
    pub metadata: Value,
    pub created_at: String,
    pub updated_at: String,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct Header {
    pub id: String,
    pub document_type: String,
    pub branch: String,
    pub name: String,
    pub slug: String,
    pub meta: Value,
    pub sig: Value,
    pub protocol_versions: Value,
    pub created_at_utc_iso: String,
    pub last_modified_at_utc_iso: String,
}
impl Header {
    pub fn key(&self) -> DocumentKey {
        DocumentKey::new(&self.id, &self.branch)
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct Document {
    pub header: Header,
    pub state: Value,
    pub initial_state: Value,
    pub revisions: BTreeMap<String, u32>,
    pub hashes: BTreeMap<String, String>,
    #[serde(default)]
    pub relationships: Vec<Edge>,
    /// The rows that place files and folders, for the listing of a drive.
    #[serde(default)]
    pub folders: ph_drive::Tree,
    /// When the document was renamed and the name that it had until then.
    /// The names in a drive depend on it. Never part of a hash.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub renames: Vec<(i64, String)>,
    /// Local projection metadata from DELETE_DOCUMENT. Never part of the
    /// hashed document scope or the serialized PHDocument.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub keep_slug: bool,
    /// Whether `state` and `initial_state` lack the nodes of a document-drive.
    /// Only the store and the replay use such a document.
    #[serde(default, skip_serializing_if = "Apart::is_no")]
    pub apart: Apart,
}

/// The stored history is intact, but this host has no model to run it with.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ModelUnavailable(pub String);
impl std::fmt::Display for ModelUnavailable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "ModelUnavailable: {}", self.0)
    }
}
impl std::error::Error for ModelUnavailable {}

pub fn model_at<'a>(models: &'a Registry, id: &str, version: u32) -> Result<&'a Model> {
    Ok(models
        .get(id, version)
        .ok_or_else(|| ModelUnavailable(format!("{id} v{version}")))?)
}

pub(crate) fn version(input: &Value, k: &str) -> Result<u32> {
    Ok(u32::try_from(
        input[k].as_u64().with_context(|| format!("missing {k}"))?,
    )?)
}

/// The complete state that an upgrade can bring.
fn snapshot(input: &Value) -> Option<&Value> {
    let states = ["initialState", "state"].map(|name| input.get(name));
    states.into_iter().flatten().find(|state| !state.is_null())
}

impl Document {
    pub fn key(&self) -> DocumentKey {
        self.header.key()
    }
    pub fn version(&self) -> u32 {
        self.state[DOCUMENT]["version"].as_u64().unwrap_or(0) as u32
    }
    pub fn ready(&self) -> bool {
        self.version() > 0
    }
    pub fn deleted(&self) -> bool {
        self.state[DOCUMENT]["isDeleted"] == true
    }
    pub fn revision(&self, scope: &str) -> u32 {
        self.revisions.get(scope).copied().unwrap_or_default()
    }
    pub fn hash(&self, scope: &str) -> &str {
        self.hashes.get(scope).map(String::as_str).unwrap_or("")
    }
    /// Visible model scopes start at revision zero. Auth only appears when
    /// there is an actual policy operation in its stream.
    pub fn scope_revisions(&self) -> BTreeMap<String, u32> {
        let mut revision = self.revisions.clone();
        for scope in self.state.as_object().into_iter().flat_map(|s| s.keys()) {
            if scope != "auth" {
                revision.entry(scope.clone()).or_default();
            }
        }
        revision
    }
    /// Return a TypeScript read-model snapshot. Its operation lists are empty,
    /// so replay and copy must start from the state at this revision.
    pub fn as_ph_document(&self) -> Value {
        self.snapshot(&self.state)
    }
    /// Only the header of this snapshot, for a document with a large state.
    pub fn header_snapshot(&self) -> Value {
        let mut header = json!(&self.header);
        header["revision"] = json!(self.scope_revisions());
        header
    }
    fn snapshot(&self, initial: &Value) -> Value {
        let mut operations = serde_json::Map::new();
        for scope in self
            .state
            .as_object()
            .into_iter()
            .flat_map(|state| state.keys())
        {
            operations.insert(scope.clone(), json!([]));
        }
        for scope in self.revisions.keys() {
            operations.entry(scope).or_insert_with(|| json!([]));
        }
        json!({"header":self.header_snapshot(),"state":self.state,"initialState":initial,"operations":operations,"clipboard":[]})
    }
    pub(crate) fn genesis(key: &DocumentKey, op: &Operation, models: &Registry) -> Result<Self> {
        check_genesis(key, &op.action)?;
        let input = &op.action.input;
        let id = &key.document_id;
        let model = input["model"].as_str().context("missing document type")?;
        ensure!(
            models.latest(model).is_some(),
            ModelUnavailable(model.to_owned())
        );
        let created = input["signing"]["createdAtUtcIso"]
            .as_str()
            .context("missing creation time")?
            .to_owned();
        let slug = input["slug"]
            .as_str()
            .filter(|s| !s.is_empty())
            .unwrap_or(id);
        validate_name(slug)?;
        let meta = if input["meta"].is_null() {
            json!({})
        } else {
            input["meta"].clone()
        };
        ensure!(meta.is_object(), "expected object metadata");
        let state = json!({"document":{"version":0,"hash":{"algorithm":"sha1","encoding":"base64"}},"auth":ph_policy::default_auth()});
        Ok(Self {
            header: Header {
                id: id.clone(),
                document_type: model.into(),
                branch: key.branch.clone(),
                name: input["name"].as_str().unwrap_or_default().into(),
                slug: slug.into(),
                meta,
                sig: json!({"publicKey":input["signing"]["publicKey"],"nonce":input["signing"]["nonce"]}),
                protocol_versions: input["protocolVersions"].clone(),
                created_at_utc_iso: created.clone(),
                last_modified_at_utc_iso: created,
            },
            state: state.clone(),
            initial_state: state,
            revisions: BTreeMap::new(),
            hashes: BTreeMap::new(),
            relationships: vec![],
            folders: ph_drive::Tree::default(),
            renames: vec![],
            keep_slug: false,
            apart: Apart::No,
        })
    }

    pub(crate) fn upgrade(&mut self, action: &Action, models: &Registry) -> Result<()> {
        let input = &action.input;
        let from = version(input, "fromVersion")?;
        let to = version(input, "toVersion")?;
        let kind = &self.header.document_type;
        // Two peers can upgrade the same version before they sync. As in
        // TypeScript, both migrations then run, one after the other.
        let follows = if from == 0 {
            self.version() == 0
        } else {
            self.ready()
        };
        ensure!(
            input["model"] == *kind
                && input["documentId"] == self.header.id
                && follows
                && to >= from
                && to > 0,
            "invalid upgrade chain"
        );
        if from == to {
            return Ok(());
        }
        let model = model_at(models, kind, to)?;
        let snapshot = snapshot(input);
        // A signed snapshot on accepted history can bridge a missing path.
        // It must never conceal a failure inside an installed migration.
        let (mut state, initial) = if from == 0 {
            (defaults(model), None)
        } else if models.has_upgrade_path(kind, from, to) {
            let next = models.migrate_document(
                kind,
                from,
                to,
                &self.snapshot(&self.initial_state),
                &serde_json::to_value(action)?,
            )?;
            (next["state"].clone(), Some(next["initialState"].clone()))
        } else {
            ensure!(
                input["initialState"].is_object(),
                "no upgrade path for {kind} v{from} to v{to}"
            );
            (self.state.clone(), None)
        };
        if let Some(snapshot) = snapshot {
            let fields = snapshot.as_object().context("expected upgrade snapshot")?;
            state
                .as_object_mut()
                .context("expected model scopes")?
                .extend(fields.clone());
        }
        ensure!(
            state[DOCUMENT].is_object()
                && state[DOCUMENT]["hash"] == json!({"algorithm":"sha1","encoding":"base64"}),
            "invalid upgrade hash"
        );
        ensure!(
            state[DOCUMENT]["isDeleted"].as_bool().unwrap_or_default() == self.deleted(),
            "upgrade cannot change deletion status"
        );
        state[DOCUMENT]["version"] = json!(to);
        for scope in [GLOBAL, LOCAL] {
            model.validate_replayed(scope, &state[scope])?;
        }
        state[AUTH] = ph_policy::resolve_snapshot_auth(
            &self.header.id,
            kind,
            &self.state[AUTH],
            &state[AUTH],
        )?;
        self.initial_state = initial
            .filter(|_| snapshot.is_none())
            .unwrap_or_else(|| state.clone());
        self.state = state;
        Ok(())
    }

    /// Take the policy of an upgrade that brings a complete state. The replay
    /// of the upgrade itself reports a policy that is wrong here.
    pub(crate) fn adopt_policy(&mut self, a: &Action) {
        let auth = snapshot(&a.input).and_then(|state| state.get(AUTH));
        let (id, kind) = (&self.header.id, &self.header.document_type);
        if let Some(auth) = auth
            && let Ok(auth) = ph_policy::resolve_snapshot_auth(id, kind, &self.state[AUTH], auth)
        {
            self.state[AUTH] = auth;
        }
    }

    pub(crate) fn delete(&mut self, a: &Action) -> Result<()> {
        ensure!(
            a.input["documentId"] == self.header.id,
            "deletion target mismatch"
        );
        let state = &mut self.state[DOCUMENT];
        state["isDeleted"] = true.into();
        state["deletedAtUtcIso"] = a.timestamp_utc_ms.clone().into();
        self.keep_slug = a.input["keepSlug"] == true;
        Ok(())
    }

    /// Apply an accepted row to the relationships. `None` changed nothing.
    pub(crate) fn change_relationship(&mut self, a: &Action) -> Result<Option<EdgeChange>> {
        let input = &a.input;
        ensure!(
            input["sourceId"] == self.header.id,
            "relationship source mismatch"
        );
        let target = input["targetId"].as_str().context("missing target")?;
        let kind = input["relationshipType"]
            .as_str()
            .context("missing relationship type")?;
        validate_name(target)?;
        validate_name(kind)?;
        ensure!(target != self.header.id, "self relationship");
        let existing = self
            .relationships
            .iter()
            .position(|r| r.target_id == target && r.relationship_type == kind);
        let metadata = &input["metadata"];
        ensure!(
            metadata.is_object() || metadata.is_null(),
            "invalid relationship metadata"
        );
        Ok(match (a.kind.as_str(), existing) {
            ("REMOVE_RELATIONSHIP", Some(index)) => {
                Some(EdgeChange::Removed(self.relationships.remove(index)))
            }
            // TypeScript accepts an update that arrives after the removal, and
            // keeps the metadata of a relationship that is added again.
            ("REMOVE_RELATIONSHIP" | "UPDATE_RELATIONSHIP", None)
            | ("ADD_RELATIONSHIP", Some(_)) => None,
            ("ADD_RELATIONSHIP", None) => {
                let edge = Edge {
                    source_id: self.header.id.clone(),
                    target_id: target.into(),
                    relationship_type: kind.into(),
                    metadata: metadata.clone(),
                    created_at: a.timestamp_utc_ms.clone(),
                    updated_at: a.timestamp_utc_ms.clone(),
                };
                self.relationships.push(edge.clone());
                Some(EdgeChange::Added(edge))
            }
            ("UPDATE_RELATIONSHIP", Some(index)) => {
                let edge = &mut self.relationships[index];
                edge.metadata = metadata.clone();
                edge.updated_at = a.timestamp_utc_ms.clone();
                Some(EdgeChange::Changed(edge.clone()))
            }
            _ => bail!("unknown relationship action"),
        })
    }
}

impl Header {
    pub fn apply(&mut self, a: &Action) -> Result<()> {
        match a.kind.as_str() {
            "SET_NAME" => self.name = a.input["name"].as_str().context("missing name")?.to_owned(),
            "SET_SLUG" => {
                let slug = a.input["slug"].as_str().context("missing slug")?;
                if !slug.is_empty() {
                    validate_name(slug)?;
                }
                self.slug = slug.to_owned();
            }
            "SET_PREFERRED_EDITOR" => match a.input.get("preferredEditor") {
                Some(Value::String(s)) if !s.is_empty() => {
                    self.meta["preferredEditor"] = s.clone().into()
                }
                Some(Value::String(_) | Value::Null) => {
                    self.meta
                        .as_object_mut()
                        .context("invalid meta")?
                        .remove("preferredEditor");
                }
                _ => bail!("invalid editor"),
            },
            _ => bail!("unsupported header action"),
        }
        Ok(())
    }
}
