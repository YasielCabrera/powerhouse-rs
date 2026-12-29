use crate::{Client, Creation, Document, DocumentKey, OperationFilter, WriteHandle};
use anyhow::{Context, Result, ensure};
use ph_reactor::{Config, ImportedHistory};
use ph_wire::{Operation, expand_signatures, normalize_signatures};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    io::{Cursor, Read, Write},
};
use zip::{ZipArchive, ZipWriter, write::SimpleFileOptions};

/// The packed size of one archive. No setting changes it.
pub const MAX_ARCHIVE_BYTES: u64 = 64 * 1024 * 1024;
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
            (HISTORY, &operations),
        ] {
            archive.start_file(name, SimpleFileOptions::default())?;
            archive.write_all(&serde_json::to_vec_pretty(value)?)?;
        }
        Ok(archive.finish()?.into_inner())
    }
    /// Read the bytes of a file. [`Client::read_archive`] uses the limit of its
    /// host instead of the default.
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let most = Config::default().max_import_bytes;
        Self::decode_within(bytes, most, |what| {
            format!("{what}. The limit is {most} bytes")
        })
    }
    fn decode_within(bytes: &[u8], most: usize, exceeded: impl Fn(&str) -> String) -> Result<Self> {
        ensure!(
            bytes.len() as u64 <= MAX_ARCHIVE_BYTES,
            "document archive too large: a packed file can have at most 64 MiB, a fixed limit"
        );
        let too_large = || exceeded("document archive too large when it is unpacked");
        let mut archive = ZipArchive::new(Cursor::new(bytes))?;
        ensure!(archive.len() <= 16, "unexpected archive entries");
        let mut remaining = most as u64;
        let mut files = BTreeMap::<String, Value>::new();
        let mut history = None;
        for i in 0..archive.len() {
            let file = archive.by_index(i)?;
            let name = file.name()?.into_owned();
            if !matches!(
                name.as_str(),
                "header.json" | "state.json" | "current-state.json" | HISTORY
            ) {
                continue;
            }
            let known = files.contains_key(&name) || name == HISTORY && history.is_some();
            ensure!(!known, "duplicate archive member");
            ensure!(file.size() <= remaining, too_large());
            let mut raw = vec![];
            file.take(remaining + 1).read_to_end(&mut raw)?;
            remaining = remaining
                .checked_sub(raw.len() as u64)
                .with_context(too_large)?;
            if name == HISTORY {
                history = Some(read_history(&raw)?);
            } else {
                files.insert(name, serde_json::from_slice(&raw)?);
            }
        }
        let operations = history.context("missing history")?;
        let value = Self {
            header: files.remove("header.json").context("missing header")?,
            initial_state: files
                .remove("state.json")
                .context("missing initial state")?,
            state: files.remove("current-state.json"),
            operations,
        };
        let key = value.key()?;
        for row in value.operations.values().flatten() {
            row.validate(&key)?;
        }
        Ok(value)
    }
}

const HISTORY: &str = "operations.json";
/// One operation at a time, because the JSON of a long history needs several
/// times the memory of its operations.
fn read_history(raw: &[u8]) -> Result<BTreeMap<String, Vec<Operation>>> {
    #[derive(Deserialize)]
    #[serde(try_from = "Value")]
    struct Entry(Operation);
    impl TryFrom<Value> for Entry {
        type Error = String;
        fn try_from(mut row: Value) -> Result<Self, String> {
            let read = || {
                let action = row.get_mut("action").context("missing action")?;
                // An earlier protocol also has signatures of another form.
                if action["type"] == "CREATE_DOCUMENT" {
                    ph_wire::check_protocol(&action["input"]["protocolVersions"])?;
                }
                normalize_signatures(action)?;
                anyhow::Ok(serde_json::from_value(row)?)
            };
            read().map(Self).map_err(|error| format!("{error:#}"))
        }
    }
    let streams: BTreeMap<String, Vec<Entry>> =
        serde_json::from_slice(raw).context("invalid operations")?;
    let mut operations = BTreeMap::new();
    for (scope, rows) in streams {
        let rows: Vec<_> = rows.into_iter().map(|Entry(row)| row).collect();
        ensure!(
            rows.iter().all(|row| row.action.scope == scope),
            "action scope mismatch"
        );
        operations.insert(scope, rows);
    }
    Ok(operations)
}

impl Client {
    /// Read the bytes of a file for an import, with the limit of this host.
    pub fn read_archive(&self, bytes: &[u8]) -> Result<Archive> {
        let reactor = self.reactor();
        let most = reactor.config().max_import_bytes;
        Archive::decode_within(bytes, most, |what| {
            reactor.exceeded(what, "maxImportBytes", most)
        })
    }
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
    /// Add an archive to this store with its ID and its history, in one commit.
    /// Only the host itself may call this, for a file that its user chose, see
    /// [`ph_reactor::Reactor::import_history`].
    pub async fn import(&self, archive: Archive) -> Result<WriteHandle> {
        Ok(self.store_archive(archive).await?.handle)
    }
    async fn store_archive(&self, archive: Archive) -> Result<ImportedHistory> {
        let key = archive.key()?;
        let document_type = archive.header["documentType"]
            .as_str()
            .context("missing document type")?
            .to_owned();
        for (scope, stream) in &archive.operations {
            for op in stream {
                op.validate(&key)?;
                ensure!(op.action.scope == *scope, "operation stream mismatch");
            }
        }
        let rows = archive.operations.into_values().flatten().collect();
        let rows = self.reactor().check_hashes(&key, rows).await?;
        let actions = rows.into_iter().map(|op| op.action).collect();
        // The current-state file is a cache. Only signed operations establish
        // content, creation protocol, policy, relationships and model version.
        let import = self.reactor().import_history(&key, document_type, actions);
        import.await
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
        let rows = archive.operations.into_values().flatten().collect();
        let rows = self.reactor().check_hashes(&key, rows).await?;
        // The current-state file is a cache, as in `import`.
        let state = self.reactor().replay_rows(&key, rows).await?.state;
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
        self.import_archive(self.read_archive(bytes)?).await
    }
    /// As `import_bytes`, for a file that is already read.
    pub async fn import_archive(&self, archive: Archive) -> Result<Imported> {
        let ImportedHistory { handle, rejected } = self.store_archive(archive).await?;
        handle.readable().await?;
        Ok(Imported {
            document: self.read().require(&handle.key).await?,
            rejected,
        })
    }
}
