//! Offline logical backup. Copy bytes only. Metadata belongs to the database
//! snapshot and reads must not advance access timestamps or the event feed.
//! `adopt` also writes metadata, because its file comes from another server.
use super::{Header, Opened, Service, Status, Writer, validate_hash};
use anyhow::{Context, Result, ensure};
use futures::TryStreamExt;
use sha2::{Digest, Sha256};

#[derive(Debug)]
pub(super) struct IntegrityError(pub &'static str);
impl std::fmt::Display for IntegrityError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.0)
    }
}
impl std::error::Error for IntegrityError {}
/// The file does not exist, or it does not have the contents of its hash.
pub fn is_unusable(error: &anyhow::Error) -> bool {
    error.is::<IntegrityError>()
}

pub(super) async fn stream(
    object: Opened,
    header: &Header,
    mut writer: Option<&mut dyn Writer>,
) -> Result<()> {
    ensure!(
        object.size == header.size_bytes,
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
            out.append(chunk).await?;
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
/// The place of a file whose metadata is not in the store of the service yet.
pub(super) fn key(service: &Service, header: &Header) -> Result<String> {
    check(header)?;
    let place = service.blobs.place(&header.hash);
    place.context("this storage does not find a file by its content")
}
fn check(header: &Header) -> Result<()> {
    validate_hash(&header.hash)?;
    ensure!(
        header.status == Status::Available,
        "attachment is not available"
    );
    Ok(())
}

impl Service {
    /// Privileged maintenance operation. It does not authorize document reads.
    pub async fn verify_object(&self, header: &Header) -> Result<()> {
        stream(self.source(header).await?, header, None).await
    }
    async fn source(&self, header: &Header) -> Result<Opened> {
        check(header)?;
        let found = match self.place(&header.hash).await {
            Ok(name) => self.blobs.open(&name, None).await?,
            Err(error) if matches!(error.downcast_ref(), Some(crate::Error::Missing)) => None,
            Err(error) => return Err(error),
        };
        Ok(found.ok_or(IntegrityError("the attachment has no bytes"))?)
    }
    /// Stream between content stores, staging a copy before publishing its
    /// digest. Refuse conflicting objects and keep successful retries idempotent.
    pub async fn copy_object_to(&self, header: &Header, destination: &Self) -> Result<()> {
        let target = key(destination, header)?;
        if let Some(found) = destination.blobs.open(&target, None).await? {
            stream(found, header, None).await?;
            return self.verify_object(header).await;
        }
        let source = self.source(header).await?;
        destination.store_verified(header, source).await?;
        Ok(())
    }
    /// Copy the bytes and check them. Returns the name of the copy.
    pub(super) async fn store_verified(&self, header: &Header, source: Opened) -> Result<String> {
        check(header)?;
        let mut writer = self.blobs.begin(Some(header.size_bytes)).await?;
        if let Err(error) = stream(source, header, Some(&mut *writer)).await {
            writer.abort().await;
            return Err(error);
        }
        let name = writer.finish(&header.hash).await?;
        let stored = self.blobs.open(&name, None).await?;
        let stored = stored.ok_or(IntegrityError("the attachment has no bytes"))?;
        stream(stored, header, None).await?;
        Ok(name)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Options;
    use bytes::Bytes;
    use object_store::memory::InMemory;
    use ph_sdk::{Reactor, Subject};
    use std::sync::Arc;

    #[tokio::test]
    async fn content_backup_crosses_backends_without_changing_revisions() -> Result<()> {
        let r = Reactor::memory(ph_examples::registry()?)?;
        let source = Service::memory(r.clone());
        let memory = || Service::new(r.clone(), Arc::new(InMemory::new()));
        let dir = tempfile::tempdir()?;
        let backup = Service::filesystem(r.clone(), dir.path())?;
        let restored = memory();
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
        let path = key(&restored, &header)?;
        let copy = restored.blobs.open(&path, None).await?.unwrap();
        assert_eq!(copy.bytes().await?, bytes);
        let mut invalid = header.clone();
        invalid.hash = "../file".into();
        assert!(source.copy_object_to(&invalid, &backup).await.is_err());
        std::fs::write(dir.path().join(&path), b"other")?;
        assert!(source.copy_object_to(&header, &backup).await.is_err());
        let empty = memory();
        assert!(backup.copy_object_to(&header, &empty).await.is_err());
        assert!(!empty.blobs.exists(&path).await?);
        assert_eq!(
            serde_json::to_value(head)?,
            serde_json::to_value(r.store().export().await?)?
        );
        Ok(())
    }
}
