use crate::{
    Admission, Client, Creation, Document, DocumentKey, OperationFilter, Outcome, WriteHandle,
};
use anyhow::{Context, Result, ensure};
use ph_wire::{Operation, expand_signatures, normalize_signatures};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    io::{Cursor, Read, Write},
};
use zip::{ZipArchive, ZipWriter, write::SimpleFileOptions};

/// The packed and the expanded size of one archive. No setting changes it.
pub const MAX_ARCHIVE_BYTES: u64 = 64 * 1024 * 1024;
const TOO_LARGE: &str = "document archive too large: the packed and the expanded file can have at most 64 MiB, a fixed limit";
/// One document with its history, as in a `.phd` file.
pub struct Archive {
    /// The header of the document.
    pub header: Value,
    /// The state before the first operation.
    pub initial_state: Value,
    /// The current state, if the file has it.
    pub state: Option<Value>,
    /// The operations of each scope.
    pub operations: BTreeMap<String, Vec<Operation>>,
}

/// The result of an import.
#[derive(Clone, Debug)]
pub struct Imported {
    /// The document in this store.
    pub document: Document,
    /// How many operations of the history had no effect, because a reducer or
    /// an access rule refused them. Each one keeps its reason.
    pub rejected: usize,
}

impl Archive {
    /// The ID and the branch of the document.
    pub fn key(&self) -> Result<DocumentKey> {
        let key = DocumentKey::new(
            self.header["id"]
                .as_str()
                .context("missing archive document id")?,
            self.header["branch"].as_str().unwrap_or("main"),
        );
        key.validate()?;
        Ok(key)
    }
    /// Write the bytes of a file.
    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut archive = ZipWriter::new(Cursor::new(Vec::new()));
        let mut operations = json!(self.operations);
        for rows in operations.as_object_mut().unwrap().values_mut() {
            for row in rows.as_array_mut().unwrap() {
                expand_signatures(&mut row["action"])?;
            }
        }
        for (name, value) in [
            ("header.json", &self.header),
            ("state.json", &self.initial_state),
            (
                "current-state.json",
                self.state.as_ref().unwrap_or(&self.initial_state),
            ),
            ("operations.json", &operations),
        ] {
            archive.start_file(name, SimpleFileOptions::default())?;
            archive.write_all(&serde_json::to_vec_pretty(value)?)?;
        }
        Ok(archive.finish()?.into_inner())
    }
    /// Read the bytes of a file.
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        ensure!(bytes.len() as u64 <= MAX_ARCHIVE_BYTES, TOO_LARGE);
        let mut archive = ZipArchive::new(Cursor::new(bytes))?;
        ensure!(archive.len() <= 16, "unexpected archive entries");
        let mut remaining = MAX_ARCHIVE_BYTES;
        let mut files = BTreeMap::new();
        for i in 0..archive.len() {
            let file = archive.by_index(i)?;
            let name = file.name()?.into_owned();
            if !matches!(
                name.as_str(),
                "header.json" | "state.json" | "current-state.json" | "operations.json"
            ) {
                continue;
            }
            ensure!(!files.contains_key(&name), "duplicate archive member");
            ensure!(file.size() <= remaining, TOO_LARGE);
            let mut raw = vec![];
            file.take(remaining + 1).read_to_end(&mut raw)?;
            remaining = remaining.checked_sub(raw.len() as u64).context(TOO_LARGE)?;
            files.insert(name, serde_json::from_slice::<Value>(&raw)?);
        }
        let mut operations = files.remove("operations.json").context("missing history")?;
        for (scope, rows) in operations.as_object_mut().context("invalid operations")? {
            for row in rows.as_array_mut().context("invalid operation stream")? {
                // An earlier protocol also has signatures of another form.
                if row["action"]["type"] == "CREATE_DOCUMENT" {
                    ph_wire::check_protocol(&row["action"]["input"]["protocolVersions"])?;
                }
                ensure!(row["action"]["scope"] == *scope, "action scope mismatch");
                normalize_signatures(&mut row["action"])?;
            }
        }
        let value = Self {
            header: files.remove("header.json").context("missing header")?,
            initial_state: files
                .remove("state.json")
                .context("missing initial state")?,
            state: files.remove("current-state.json"),
            operations: serde_json::from_value(operations)?,
        };
        let key = value.key()?;
        for row in value.operations.values().flatten() {
            row.validate(&key)?;
        }
        Ok(value)
    }
}
impl Client {
    /// Read a document of this store with its history.
    pub async fn export(&self, key: &DocumentKey) -> Result<Archive> {
        let view = self.read();
        let doc = view.require(key).await?;
        ensure!(
            view.can_export(&doc).await?,
            "cannot export restricted document"
        );
        let rows = view
            .operations(&doc.key(), &OperationFilter::default())
            .await?;
        let mut operations = BTreeMap::<String, Vec<Operation>>::new();
        for row in rows {
            operations
                .entry(row.context.scope)
                .or_default()
                .push(row.operation);
        }
        let mut header = json!(doc.header);
        header["revision"] = json!(doc.revisions);
        ensure!(
            view.can_export(&doc).await?
                && doc
                    .revisions
                    .iter()
                    .all(|(s, r)| operations.get(s).map(Vec::len).unwrap_or(0) == *r as usize),
            "document changed during export"
        );
        Ok(Archive {
            header,
            initial_state: doc.initial_state,
            state: Some(doc.state),
            operations,
        })
    }
    /// Add an archive to this store with its ID and its history.
    pub async fn import(&self, archive: Archive) -> Result<WriteHandle> {
        let key = archive.key()?;
        let document_type = archive.header["documentType"]
            .as_str()
            .context("missing document type")?
            .to_owned();
        self.reactor()
            .check_hashes(&key, archive.operations.values().flatten().cloned())
            .await?;
        let mut actions = vec![];
        for (scope, mut stream) in archive.operations {
            stream.sort_by_key(|op| op.index);
            for op in stream {
                op.validate(&key)?;
                ensure!(op.action.scope == scope, "operation stream mismatch");
                actions.push(op.action);
            }
        }
        // The current-state file is a cache. Only signed operations establish
        // content, creation protocol, policy, relationships and model version.
        self.reactor()
            .submit_as(
                &key,
                actions,
                Admission::Peer {
                    channel: "archive".into(),
                    document_type,
                },
            )
            .await
    }
    /// Add the content of an archive as a new document with an ID of its own,
    /// for example because this store has the document already. The operations
    /// give the content, but the new document does not get them, as with
    /// [`Client::duplicate`].
    pub async fn import_copy(&self, archive: Archive, name: &str) -> Result<Document> {
        let key = archive.key()?;
        let header = &archive.header;
        let document_type = header["documentType"].as_str();
        let document_type = document_type.context("missing document type")?;
        let rows = || archive.operations.values().flatten().cloned();
        self.reactor().check_hashes(&key, rows()).await?;
        // The current-state file is a cache, as in `import`.
        let state = self.reactor().replay_rows(&key, rows()).await?.state;
        let options = Creation {
            name: name.into(),
            branch: key.branch.clone(),
            meta: header
                .get("meta")
                .cloned()
                .map(serde_json::from_value)
                .transpose()?,
            ..Default::default()
        };
        let (key, actions) = self.prepare_state(&key.document_id, document_type, state, options)?;
        self.execute(&key, actions).await?.document().await
    }
    /// Store the document of an archive. An action that its reducer or an access
    /// rule refused is a normal part of a history, so it is no failure here.
    pub async fn import_bytes(&self, bytes: &[u8]) -> Result<Imported> {
        self.import_archive(Archive::decode(bytes)?).await
    }
    /// As `import_bytes`, for a file that is already read.
    pub async fn import_archive(&self, archive: Archive) -> Result<Imported> {
        let handle = self.import(archive).await?;
        let job = handle.readable().await?;
        job.ensure_success()?;
        let outcomes = job
            .result
            .iter()
            .flat_map(|result| result.outcomes.values());
        Ok(Imported {
            rejected: outcomes
                .filter(|outcome| !matches!(outcome, Outcome::Applied))
                .count(),
            document: self.read().require(&handle.key).await?,
        })
    }
}
