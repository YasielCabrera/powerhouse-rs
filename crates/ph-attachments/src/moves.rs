//! The files of a drive that moves to another object of its server. Each
//! object has a folder of its own in the storage, and the new one copies them.
use crate::{Blobs, HEADER, Header, OWNERS, Pending, RESERVATION, Service, Status};
use anyhow::{Context, Result, ensure};
use futures::TryStreamExt;
use ph_attachment_core::names;
use ph_store::Commit;
use ph_wire::{DocumentKey, parse_millis};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};

/// The name of the door of [`ph_sdk::Reactor::enter`] for the end of an upload.
/// No document has it.
pub const UPLOADS: &str = "uploads\u{1}";
/// A client stores a file before the edit that names it. So a file that came
/// in this time moves with every drive.
const RECENT: i64 = 60 * 60 * 1000;

/// A file in the storage of another object.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct FilePlace {
    header: Header,
    name: String,
    /// The account that stored it first.
    owner: Option<Value>,
}
impl FilePlace {
    pub fn hash(&self) -> &str {
        &self.header.hash
    }
}

/// What [`Service::files_of`] read already. The next call with it reads only
/// the operations that came later.
#[derive(Debug, Default)]
pub struct Named(BTreeMap<DocumentKey, Names>);
#[derive(Debug, Default)]
struct Names {
    /// The place of the last operation in the log.
    read: u64,
    hashes: BTreeSet<String>,
}

impl Service {
    /// The files that any operation of these documents names, and those that
    /// came a moment ago.
    pub async fn files_of(
        &self,
        documents: &[DocumentKey],
        named: &mut Named,
    ) -> Result<Vec<FilePlace>> {
        let store = self.reactor.store();
        let mut hashes = BTreeSet::new();
        for key in documents {
            let known = named.0.entry(key.clone()).or_default();
            loop {
                let (id, branch) = (&key.document_id, &key.branch);
                let rows = store.document(id, branch, known.read, 256).await?;
                let Some(last) = rows.last() else { break };
                known.read = last.ordinal;
                for row in &rows {
                    known.hashes.extend(names(&row.payload));
                }
            }
            hashes.extend(known.hashes.iter().cloned());
        }
        let recent = store.now_ms().await? as i64 - RECENT;
        let mut after: Option<String> = None;
        loop {
            let page = store.scan(HEADER, "", after.as_deref(), 512).await?;
            let Some(last) = page.last() else { break };
            after = Some(last.key.clone());
            for row in page {
                let at = row.value["lastAccessedAtUtc"].as_str().map(parse_millis);
                if at.is_some_and(|at| at.is_ok_and(|at| at > recent)) {
                    hashes.insert(row.key);
                }
            }
        }
        let mut places = vec![];
        for hash in hashes {
            let Some(header) = store.get(HEADER, &hash).await?.value else {
                continue;
            };
            let header: Header = serde_json::from_value(header)?;
            // Another one is already lost here.
            if header.status == Status::Available
                && let Some(name) = self.find_place(&hash).await?
            {
                let owner = store.get(OWNERS, &hash).await?.value;
                places.push(FilePlace {
                    header,
                    name,
                    owner,
                });
            }
        }
        Ok(places)
    }
    /// Which of these files this object does not have.
    pub async fn lacks(&self, hashes: BTreeSet<String>) -> Result<BTreeSet<String>> {
        let mut lacking = BTreeSet::new();
        for hash in hashes {
            if !self.is_available(&hash).await? {
                lacking.insert(hash);
            }
        }
        Ok(lacking)
    }
    /// Copy a file from the storage of another object. The limits of accounts
    /// count it, but do not refuse it.
    pub async fn take_file(&self, file: &FilePlace, from: &dyn Blobs) -> Result<()> {
        let hash = file.hash();
        if self.is_available(hash).await? {
            return Ok(());
        }
        let bytes = file.header.size_bytes;
        let opened = from.open(&file.name, None).await?;
        let mut blocks = opened
            .context("the file is not in the storage")?
            .into_stream();
        let mut writer = self.blobs.begin(Some(bytes)).await?;
        let mut digest = Sha256::new();
        let copied = async {
            while let Some(block) = blocks.try_next().await? {
                digest.update(&block);
                writer.append(block).await?;
            }
            ensure!(
                hex::encode(digest.finalize()) == hash,
                "the file is damaged"
            );
            anyhow::Ok(())
        };
        if let Err(error) = copied.await {
            writer.abort().await;
            return Err(error);
        }
        let name = writer.finish(hash).await?;
        for _ in 0..8 {
            let known = self.reactor.store().get(HEADER, hash).await?;
            let mut batch = Commit::default();
            if known
                .value
                .is_none_or(|header| header["status"] != "available")
            {
                let owner = file.owner.as_ref();
                let account = owner.and_then(|owner| owner["account"].as_str());
                let more = |sum: u64| sum.saturating_add(bytes);
                self.add(&mut batch, account, more).await?;
            }
            if let Some(owner) = &file.owner {
                batch.put(OWNERS, hash, owner.clone());
            }
            self.settle_place(&mut batch, hash, &name).await?;
            self.start_again(&mut batch, hash).await?;
            batch
                .guard(HEADER, hash, known.revision)
                .put(HEADER, hash, json!(file.header));
            match self.reactor.store().commit(batch).await {
                Err(error) if error.is_conflict() => {}
                result => {
                    result?;
                    self.changed();
                    return Ok(());
                }
            }
        }
        // The comparison with the storage finds the bytes.
        anyhow::bail!("attachment store busy")
    }
    /// End the open uploads for these documents, and those that name neither one
    /// nor a drive. A
    /// client that goes on begins again, and then in the right object.
    pub async fn forget_uploads(&self, documents: &BTreeSet<String>) -> Result<()> {
        let store = self.reactor.store();
        let mut after: Option<String> = None;
        loop {
            let page = store.scan(RESERVATION, "", after.as_deref(), 256).await?;
            let Some(last) = page.last() else {
                return Ok(());
            };
            after = Some(last.key.clone());
            for row in page {
                let pending: Pending = serde_json::from_value(row.value)?;
                let document = pending.reservation.options.document_id.as_ref();
                let place = document.or(pending.drive.as_ref());
                if place.is_none_or(|id| documents.contains(id)) {
                    let mut batch = Commit::default();
                    pending.remove(&mut batch);
                    store.commit(batch).await?;
                }
            }
        }
    }
}
