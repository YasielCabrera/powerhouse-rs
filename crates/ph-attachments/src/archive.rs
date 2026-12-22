//! Offline logical backup. Copy bytes only. Metadata belongs to the database
//! snapshot and reads must not advance access timestamps or the event feed.
//! `adopt` also writes metadata, because its file comes from another server.
use super::{HEADER, Header, Service, Status, validate_hash};
use anyhow::{Result, ensure};
use futures::TryStreamExt;
use object_store::{
    GetResult, ObjectStoreExt, buffered::BufWriter, local::LocalFileSystem, path::Path,
};
use ph_store::Commit;
use serde_json::json;
use sha2::{Digest, Sha256};
use tokio::io::AsyncWriteExt;

#[derive(Debug)]
pub(super) struct IntegrityError(&'static str);
impl std::fmt::Display for IntegrityError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.0)
    }
}
impl std::error::Error for IntegrityError {}
/// The file does not exist, or it does not have the contents of its hash.
pub fn is_unusable(error: &anyhow::Error) -> bool {
    error.is::<IntegrityError>()
        || matches!(
            error.downcast_ref(),
            Some(object_store::Error::NotFound { .. })
        )
}

async fn stream(
    object: GetResult,
    header: &Header,
    mut writer: Option<&mut BufWriter>,
) -> Result<()> {
    ensure!(
        object.meta.size == header.size_bytes,
        IntegrityError("attachment length mismatch")
    );
    let mut digest = Sha256::new();
    let mut total = 0u64;
    let mut bytes = object.into_stream();
    while let Some(chunk) = bytes.try_next().await? {
        total = total
            .checked_add(chunk.len() as u64)
            .ok_or_else(|| anyhow::anyhow!("attachment length overflow"))?;
        ensure!(
            total <= header.size_bytes,
            IntegrityError("attachment length mismatch")
        );
        digest.update(&chunk);
        if let Some(out) = writer.as_mut() {
            out.put(chunk).await?;
        }
    }
    ensure!(
        total == header.size_bytes,
        IntegrityError("attachment length mismatch")
    );
    ensure!(
        hex::encode(digest.finalize()) == header.hash,
        IntegrityError("attachment checksum mismatch")
    );
    Ok(())
}
fn key(service: &Service, header: &Header) -> Result<Path> {
    validate_hash(&header.hash)?;
    ensure!(
        header.status == Status::Available,
        "attachment is not available"
    );
    Ok(service.location(&header.hash))
}

impl Service {
    /// Privileged maintenance operation. It does not authorize document reads.
    pub async fn verify_object(&self, header: &Header) -> Result<()> {
        stream(self.objects.get(&key(self, header)?).await?, header, None).await
    }
    /// Stream between content stores, staging a copy before publishing its
    /// digest. Refuse conflicting objects and keep successful retries idempotent.
    pub async fn copy_object_to(&self, header: &Header, destination: &Self) -> Result<()> {
        let target = key(destination, header)?;
        match destination.objects.get(&target).await {
            Ok(found) => {
                stream(found, header, None).await?;
                return self.verify_object(header).await;
            }
            Err(object_store::Error::NotFound { .. }) => {}
            Err(error) => return Err(error.into()),
        }
        let source = self.objects.get(&key(self, header)?).await?;
        destination.store_verified(header, source).await
    }
    /// Take a file with its metadata from the store of another server. Returns
    /// false when this store has the attachment already.
    pub async fn adopt(&self, header: &Header, file: &std::path::Path) -> Result<bool> {
        let target = key(self, header)?;
        let store = self.reactor.store();
        let current = store.get(HEADER, &header.hash).await?;
        if current.value.is_some_and(|v| v["status"] == "available") {
            return Ok(false);
        }
        match self.objects.get(&target).await {
            // An earlier call stopped before it wrote the metadata.
            Ok(found) => stream(found, header, None).await?,
            Err(object_store::Error::NotFound { .. }) => {
                let source = LocalFileSystem::new()
                    .get(&Path::from_absolute_path(file)?)
                    .await?;
                self.store_verified(header, source).await?;
            }
            Err(error) => return Err(error.into()),
        }
        self.ensure_stored(&header.hash).await?;
        let mut commit = Commit::default();
        self.recover(&mut commit, header).await?;
        self.start_again(&mut commit, &header.hash).await?;
        commit.guard(HEADER, &header.hash, current.revision).put(
            HEADER,
            &header.hash,
            json!(header),
        );
        store.commit(commit).await?;
        Ok(true)
    }
    pub(super) async fn store_verified(&self, header: &Header, source: GetResult) -> Result<()> {
        let target = key(self, header)?;
        let staged = self.stage();
        let temporary = &staged.path;
        let mut writer = self.writer(&staged);
        let result = async {
            stream(source, header, Some(&mut writer)).await?;
            writer.shutdown().await?;
            self.objects.rename(temporary, &target).await?;
            self.verify_object(header).await
        }
        .await;
        if result.is_err() {
            let _ = writer.abort().await;
            let _ = self.objects.delete(temporary).await;
        }
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Options;
    use bytes::Bytes;
    use ph_sdk::{Reactor, Subject};

    #[tokio::test]
    async fn content_backup_crosses_backends_without_changing_revisions() -> Result<()> {
        let r = Reactor::memory(ph_examples::registry()?)?;
        let source = Service::memory(r.clone());
        let dir = tempfile::tempdir()?;
        let backup = Service::filesystem(r.clone(), dir.path())?;
        let restored = Service::memory(r.clone());
        let subject = Subject {
            address: None,
            key: Some("owner".into()),
        };
        let id = source
            .reserve(&subject, Options::new("notes.txt", "text/plain"))
            .await?
            .reservation_id;
        let bytes = Bytes::from_static(b"notes");
        let hash = crate::hash(&bytes);
        source.put(&subject, &id, bytes.clone()).await?;
        let header = source.stat(&hash).await?;
        let head = r.store().export().await?;
        source.copy_object_to(&header, &backup).await?;
        backup.copy_object_to(&header, &restored).await?;
        backup.copy_object_to(&header, &restored).await?;
        let path = restored.location(&hash);
        assert_eq!(restored.objects.get(&path).await?.bytes().await?, bytes);
        let mut invalid = header.clone();
        invalid.hash = "../file".into();
        assert!(source.copy_object_to(&invalid, &backup).await.is_err());
        backup
            .objects
            .put(&path, Bytes::from_static(b"other").into())
            .await?;
        assert!(source.copy_object_to(&header, &backup).await.is_err());
        let empty = Service::memory(r.clone());
        assert!(backup.copy_object_to(&header, &empty).await.is_err());
        assert!(empty.objects.get(&path).await.is_err());
        assert_eq!(
            serde_json::to_value(head)?,
            serde_json::to_value(r.store().export().await?)?
        );
        Ok(())
    }
}
