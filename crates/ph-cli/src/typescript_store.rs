//! Loads the documents of a TypeScript Reactor. `import-desktop` and
//! `import-server` share it. Node reads the store, because only the TypeScript
//! packages can open a PGlite folder.
use crate::import_folder::ImportFolder;
use anyhow::{Context, Result, ensure};
use ph_attachments::Header;
use ph_identity::PermissionLevel;
use ph_runtime::{Builder, Config, Runtime};
use ph_sdk::{Action, DocumentKey, LoadPlan, Operation, Subject, rebuild::EarlierDrive};
use ph_store::StoreError;
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    io::{BufRead, BufReader},
    path::PathBuf,
    process::Command,
};

const PEER: &str = "typescript-import";

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum Record {
    Document(Document),
    Marker(Marker),
    Permissions(Permissions),
    Attachment(Header),
    Remote(Remote),
    /// Work that stays for the operator.
    Manual(String),
}
#[derive(Deserialize)]
pub struct Document {
    pub id: String,
    #[serde(rename = "type")]
    pub document_type: String,
    pub name: String,
    pub deleted: bool,
    pub reason: Option<String>,
    pub drive: Option<EarlierDrive>,
    /// The hashes of the files that the document names.
    pub attachments: Vec<String>,
    branches: Vec<Branch>,
}
#[derive(Deserialize)]
struct Branch {
    branch: String,
    jobs: Value,
    hashes: BTreeMap<String, String>,
}
#[derive(Deserialize)]
pub struct Marker {
    pub id: String,
    pub operation: Value,
    pub drives: BTreeSet<String>,
}
#[derive(Deserialize)]
pub struct Permissions {
    pub id: String,
    pub owner: Option<String>,
    pub protected: Option<bool>,
    pub users: Vec<Grant>,
    pub operations: Vec<Grant>,
}
/// A connection of the TypeScript server to another one.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Remote {
    pub name: String,
    pub id: String,
    pub drive: Option<String>,
    pub branch: Option<String>,
    /// Without credentials.
    pub url: Option<String>,
    pub documents: Vec<String>,
    pub scopes: Vec<String>,
    pub interval_ms: Option<u64>,
    /// The names of the settings that have no counterpart here.
    pub lost: Vec<String>,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Grant {
    pub user: String,
    pub by: String,
    pub created_at: String,
    pub updated_at: String,
    pub level: Option<PermissionLevel>,
    pub operation: Option<String>,
}
impl Marker {
    pub fn operation(&self) -> Result<Operation> {
        let mut operation = self.operation.clone();
        ph_wire::normalize_signatures(&mut operation["action"])?;
        Ok(serde_json::from_value(operation)?)
    }
}

/// A runtime that takes the account of each signer from the store. The server
/// checked it before it accepted the operation, and the credential can be gone.
/// With other accounts, a rule that names one would give another state.
pub fn builder(config: Config) -> Builder {
    Builder::new(config)
        .trust(|action: &Action| Ok(Subject::from_verified_action(&json!(action)).address))
}

/// The place for the copy of the store and everything that an import reads from
/// it.
pub fn work_folder() -> Result<ImportFolder> {
    ImportFolder::new_in(&std::env::temp_dir(), "ph-typescript-store-")
}

/// What the store held when Node read it. The store itself is closed again.
pub struct Contents(PathBuf);
impl Contents {
    /// `name` is the store in the words of the operator.
    pub fn read(
        sdk: &Option<PathBuf>,
        work: &ImportFolder,
        runtime: &Runtime,
        name: &str,
        mut request: Value,
    ) -> Result<Self> {
        let reactor = runtime.reactor();
        request["models"] = reactor
            .registry()
            .iter()
            .map(|m| json!({"id":m.id(),"version":m.version()}))
            .collect();
        let output = work.path().join("records.jsonl");
        fs::write(&output, "")?;
        request["output"] = json!(output);
        request["work"] = json!(work.path());
        let path = work.path().join("request.json");
        fs::write(&path, serde_json::to_vec(&request)?)?;
        let result = Command::new("node")
            .arg("crates/ph-cli/js/typescript-store.mjs")
            .arg(&path)
            .stdin(work.in_use()?)
            .current_dir(crate::sdk::with_packages(sdk.as_deref())?)
            .output()
            .context("starting Node, which reads the TypeScript store")?;
        ensure!(
            result.status.success(),
            "could not read {name}\n{}",
            String::from_utf8_lossy(&result.stderr).trim_end()
        );
        Ok(Self(output))
    }
    pub fn records(&self) -> Result<impl Iterator<Item = Result<Record>>> {
        let lines = BufReader::new(fs::File::open(&self.0)?).lines();
        Ok(lines.map(|line| Ok(serde_json::from_str(&line?)?)))
    }
    pub fn documents(&self) -> Result<impl Iterator<Item = Result<Document>>> {
        Ok(self.records()?.filter_map(|record| match record {
            Ok(Record::Document(document)) => Some(Ok(document)),
            Ok(_) => None,
            Err(error) => Some(Err(error)),
        }))
    }
}

/// An error of the store says nothing about the document.
pub fn about_store(error: &anyhow::Error) -> bool {
    let mut causes = error.chain().filter_map(|cause| cause.downcast_ref());
    causes.any(StoreError::is_temporary)
}

pub struct Loaded {
    /// False if the store had the complete document already.
    pub added: bool,
    pub operations: usize,
    /// Operations that a reducer or an access rule refused in the original too.
    pub rejected: usize,
}
impl Document {
    /// The document in a list for the operator.
    pub fn skipped(&self, reason: &str) -> Value {
        let mut value =
            json!({"id":self.id,"name":self.name,"type":self.document_type,"reason":reason});
        if self.deleted {
            value["deleted"] = json!(true);
        }
        value
    }
    /// Add what the store does not have, and compare the state hash of each
    /// operation with the original.
    pub async fn load(&mut self, runtime: &Runtime) -> Result<Loaded> {
        let failed = format!("importing {} ({})", self.name, self.id);
        let mut result = Loaded {
            added: false,
            operations: 0,
            rejected: 0,
        };
        for part in std::mem::take(&mut self.branches) {
            let key = DocumentKey::new(&self.id, &part.branch);
            let added = self.load_branch(runtime, &key, part, &mut result).await;
            result.added |= added.with_context(|| failed.clone())?;
        }
        Ok(result)
    }
    async fn load_branch(
        &self,
        runtime: &Runtime,
        key: &DocumentKey,
        part: Branch,
        result: &mut Loaded,
    ) -> Result<bool> {
        let reactor = runtime.reactor();
        let missing = |history: &ph_sdk::reactor::History| {
            let effective = history.effective();
            let known: BTreeSet<_> = effective.iter().map(|op| op.id.as_str()).collect();
            part.hashes.keys().any(|id| !known.contains(id.as_str()))
        };
        let mut history = reactor.history(key).await?;
        let add = missing(&history);
        if add {
            // One job at a time, because each one can have the full size.
            for mut plan in LoadPlan::parse(part.jobs)? {
                plan.depends_on.clear();
                runtime.client.load_batch(PEER, vec![plan]).await?;
            }
            history = reactor.history(key).await?;
            ensure!(!missing(&history), "a part of its history was refused");
        }
        let rows = history.effective();
        // A document that has new edits here has a merged state.
        ensure!(
            rows.len() > part.hashes.len()
                || rows
                    .iter()
                    .all(|op| op.lacks_hash() || part.hashes.get(&op.id) == Some(&op.hash)),
            "it differs from the original after the replay"
        );
        result.operations += part.hashes.len();
        result.rejected += rows
            .iter()
            .filter(|op| part.hashes.contains_key(&op.id))
            .filter(|op| op.error.is_some() || op.denied_reason.is_some())
            .count();
        Ok(add)
    }
}

/// Give a drive with an earlier format a new drive with the same documents.
pub async fn rebuild(drive: &EarlierDrive, runtime: &Runtime) -> Result<Value> {
    let id = drive.rebuild(&runtime.client).await;
    let id = id.with_context(|| format!("making a new drive for {}", drive.name))?;
    Ok(json!({"name":drive.name,"earlierId":drive.id,"id":id}))
}
