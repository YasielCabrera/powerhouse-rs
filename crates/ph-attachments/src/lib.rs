//! Switchboard attachment reservations, integrity-checked streaming writes
//! and content-addressed storage. A hash identifies bytes, never a read grant.
mod archive;
pub use archive::is_unusable;
mod folder;
pub use folder::{create_private, is_open_to_others, open_folder_warning};
mod http;
mod packages;
pub use packages::{PackageAttachments, Streams};
mod references;
mod replica;
mod s3;
pub use replica::{Replica, TransferMode, TransferReport};
pub use s3::S3Config;
mod staging;
mod transfer;
use anyhow::{Context, Result, ensure};
use bytes::Bytes;
use futures::{Stream, StreamExt};
pub use http::{Routes, router};
pub use object_store;
use object_store::{
    ObjectStore, ObjectStoreExt, local::LocalFileSystem, memory::InMemory, path::Path,
};
use ph_sdk::{Reactor, Subject};
use ph_store::Commit;
use ph_wire::{millis_iso, parse_millis, timestamp};
pub use references::DownloadSigner;
use serde::{Deserialize, Serialize};
use serde_json::json;
use sha2::{Digest, Sha256};
use std::sync::Arc;
use tokio::io::AsyncWriteExt;
pub use transfer::{Fetch, Remote};

const HEADER: &str = "attachments.metadata";
const RESERVATION: &str = "attachments.reservations";

use ph_attachment_core::validate_hash;
pub use ph_attachment_core::{
    Error, Header, Options, Reservation, Status, Upload, applied_references, hash, parse_ref,
    reference, references,
};

#[derive(Serialize, Deserialize)]
struct Pending {
    owner: Subject,
    reservation: Reservation,
    #[serde(default)]
    direct: bool,
}
#[derive(Clone)]
pub struct Service {
    reactor: Reactor,
    objects: Arc<dyn ObjectStore>,
    /// The folder of `objects`, if they are files.
    root: Option<std::path::PathBuf>,
    staging_failed: Arc<std::sync::atomic::AtomicBool>,
    #[cfg(feature = "s3")]
    direct: Option<s3::direct::Direct>,
    replication: Arc<std::sync::Mutex<std::collections::BTreeMap<String, TransferReport>>>,
    fetching: Arc<std::sync::atomic::AtomicUsize>,
    pub max_bytes: u64,
    pub ttl_seconds: u32,
}

impl Service {
    fn location(&self, hash: &str) -> Path {
        #[cfg(feature = "s3")]
        if self.direct.is_some() {
            return Path::from(format!("{}/{}/{}", &hash[..2], &hash[2..4], hash));
        }
        Path::from(format!("content/{}/{}", &hash[..2], hash))
    }
    pub fn uses_direct_uploads(&self) -> bool {
        #[cfg(feature = "s3")]
        return self.direct.is_some();
        #[cfg(not(feature = "s3"))]
        false
    }
    pub fn new(reactor: Reactor, objects: Arc<dyn ObjectStore>) -> Self {
        Self {
            reactor,
            objects,
            root: None,
            staging_failed: Default::default(),
            #[cfg(feature = "s3")]
            direct: None,
            replication: Default::default(),
            fetching: Default::default(),
            max_bytes: 256 * 1024 * 1024,
            ttl_seconds: 3600,
        }
    }
    pub fn memory(reactor: Reactor) -> Self {
        Self::new(reactor, Arc::new(InMemory::new()))
    }
    pub fn filesystem(reactor: Reactor, directory: impl AsRef<std::path::Path>) -> Result<Self> {
        let directory = directory.as_ref();
        if directory.is_dir() {
            if is_open_to_others(directory) {
                tracing::warn!("{}", open_folder_warning(directory));
            }
        } else {
            create_private(directory)?;
        }
        let objects = Arc::new(LocalFileSystem::new_with_prefix(directory)?);
        let mut service = Self::new(reactor, objects);
        service.root = Some(directory.to_owned());
        Ok(service)
    }
    #[cfg(feature = "s3")]
    pub fn s3(reactor: Reactor, bucket: &str) -> Result<Self> {
        let store = object_store::aws::AmazonS3Builder::from_env()
            .with_bucket_name(bucket)
            .build()?;
        Ok(Self::new(reactor, Arc::new(store)))
    }
    pub async fn reserve(&self, user: &Subject, options: Options) -> Result<Reservation> {
        self.reserve_inner(user, options, true, false).await
    }
    async fn reserve_inner(
        &self,
        user: &Subject,
        options: Options,
        disclose: bool,
        direct: bool,
    ) -> Result<Reservation> {
        options.validate()?;
        ensure!(!direct || options.client_hash.is_some(), Error::Invalid);
        ensure!(
            options.size_bytes.is_none_or(|n| n <= self.max_bytes),
            Error::TooLarge
        );
        if direct && let Some(claim) = &options.client_hash {
            match self.stat(claim).await {
                Ok(h) if h.status == Status::Available => {
                    return Err(Error::AlreadyExists(reference(claim)?).into());
                }
                Err(e) if !matches!(e.downcast_ref::<Error>(), Some(Error::Missing)) => {
                    return Err(e);
                }
                _ => {}
            }
        }
        if disclose
            && let Some(claim) = &options.client_hash
            && let Some(value) = self.reactor.store().get(HEADER, claim).await?.value
            && value["status"] == "available"
        {
            return Err(Error::AlreadyExists(reference(claim)?).into());
        }
        let now = self.reactor.store().now_ms().await? as i64;
        let reservation = Reservation {
            reservation_id: uuid::Uuid::new_v4().to_string(),
            reference: options.client_hash.as_deref().map(reference).transpose()?,
            created_at_utc: millis_iso(now)?,
            expires_at_utc: millis_iso(now + i64::from(self.ttl_seconds) * 1000)?,
            options,
        };
        let mut commit = Commit::default();
        commit
            .guard(RESERVATION, &reservation.reservation_id, 0)
            .put(
                RESERVATION,
                &reservation.reservation_id,
                json!(Pending {
                    owner: user.clone(),
                    direct,
                    reservation: reservation.clone()
                }),
            );
        #[cfg(feature = "s3")]
        if direct {
            commit.put(
                s3::direct::CLEANUP,
                &reservation.reservation_id,
                json!(reservation.expires_at_utc),
            );
        }
        self.reactor.store().commit(commit).await?;
        Ok(reservation)
    }
    async fn pending(&self, user: &Subject, id: &str) -> Result<(u64, Reservation)> {
        let record = self.reactor.store().get(RESERVATION, id).await?;
        let stored: Pending = serde_json::from_value(record.value.ok_or(Error::Missing)?)?;
        ensure!(
            stored.owner == *user
                && parse_millis(&stored.reservation.expires_at_utc)?
                    > self.reactor.store().now_ms().await? as i64,
            Error::Missing
        );
        Ok((record.revision, stored.reservation))
    }
    pub async fn reservation(&self, user: &Subject, id: &str) -> Result<Reservation> {
        Ok(self.pending(user, id).await?.1)
    }
    pub async fn cancel(&self, user: &Subject, id: &str) -> Result<()> {
        let (revision, _) = self.pending(user, id).await?;
        let mut commit = Commit::default();
        commit
            .guard(RESERVATION, id, revision)
            .delete(RESERVATION, id);
        self.reactor.store().commit(commit).await?;
        Ok(())
    }
    pub async fn sweep(&self) -> Result<usize> {
        let mut count = 0;
        let mut after = None;
        let now = self.reactor.store().now_ms().await? as i64;
        loop {
            let page = self
                .reactor
                .store()
                .scan(RESERVATION, "", after.as_deref(), 512)
                .await?;
            let done = page.len() < 512;
            for record in page {
                after = Some(record.key.clone());
                let pending: Pending = serde_json::from_value(record.value)?;
                #[cfg(feature = "s3")]
                if pending.direct
                    && self.direct.is_some()
                    && self
                        .finish_direct(&pending.reservation, record.revision)
                        .await?
                        .is_some()
                {
                    count += 1;
                    continue;
                }
                if parse_millis(&pending.reservation.expires_at_utc)? <= now {
                    let mut commit = Commit::default();
                    commit
                        .guard(RESERVATION, &record.key, record.revision)
                        .delete(RESERVATION, &record.key);
                    match self.reactor.store().commit(commit).await {
                        Err(e) if e.is_conflict() => continue,
                        Err(e) => return Err(e.into()),
                        Ok(_) => count += 1,
                    }
                }
            }
            if done {
                #[cfg(feature = "s3")]
                if self.direct.is_some() {
                    self.cleanup_incoming(now).await?;
                }
                self.sweep_staging().await;
                return Ok(count);
            }
        }
    }
    pub async fn put(&self, user: &Subject, id: &str, data: Bytes) -> Result<Upload> {
        self.upload(user, id, futures::stream::once(async { Ok(data) }))
            .await
    }
    pub async fn upload(
        &self,
        user: &Subject,
        id: &str,
        body: impl Stream<Item = Result<Bytes>> + Send,
    ) -> Result<Upload> {
        self.ingest(user, id, body, None).await
    }
    async fn ingest(
        &self,
        user: &Subject,
        id: &str,
        body: impl Stream<Item = Result<Bytes>> + Send,
        created: Option<String>,
    ) -> Result<Upload> {
        let (rev, r) = self.pending(user, id).await?;
        let mut staged = self.stage();
        let staging = staged.path.clone();
        let mut writer = self.writer(&staged);
        let mut total = 0u64;
        let mut digest = Sha256::new();
        futures::pin_mut!(body);
        let write = async {
            while let Some(chunk) = body.next().await {
                let chunk = chunk?;
                total = total
                    .checked_add(chunk.len() as u64)
                    .ok_or(Error::TooLarge)?;
                ensure!(total <= self.max_bytes, Error::TooLarge);
                digest.update(&chunk);
                writer.put(chunk).await?;
                staged.touch().await;
            }
            let hash = hex::encode(digest.finalize());
            if let Some(size) = r.options.size_bytes
                && size != total
            {
                return Err(Error::SizeMismatch {
                    declared: size,
                    actual: total,
                }
                .into());
            }
            if let Some(claim) = &r.options.client_hash
                && claim != &hash
            {
                return Err(Error::HashMismatch {
                    claimed: claim.clone(),
                    actual: hash,
                }
                .into());
            }
            ensure!(
                parse_millis(&r.expires_at_utc)? > self.reactor.store().now_ms().await? as i64,
                Error::Missing
            );
            writer.shutdown().await?;
            Ok::<_, anyhow::Error>(hash)
        }
        .await;
        let hash = match write {
            Ok(hash) => hash,
            Err(error) => {
                let _ = writer.abort().await;
                let _ = self.objects.delete(&staging).await;
                return Err(error);
            }
        };
        let target = self.location(&hash);
        if let Err(err) = self.objects.rename(&staging, &target).await {
            let _ = self.objects.delete(&staging).await;
            return Err(err.into());
        }
        let source = if created.is_none() { "local" } else { "sync" };
        let now = timestamp();
        let header = Header {
            hash: hash.clone(),
            mime_type: r.options.mime_type,
            file_name: r.options.file_name,
            extension: r.options.extension,
            size_bytes: total,
            status: Status::Available,
            source: source.into(),
            created_at_utc: created.unwrap_or_else(|| now.clone()),
            last_accessed_at_utc: now,
            expires_at_utc: None,
        };
        self.publish(id, rev, header).await
    }
    async fn publish(&self, id: &str, rev: u64, header: Header) -> Result<Upload> {
        let hash = header.hash.clone();
        let reference = reference(&hash)?;
        for _ in 0..8 {
            let existing = self.reactor.store().get(HEADER, &hash).await?;
            let mut selected = header.clone();
            if let Some(item) = existing.value
                && item["status"] == "available"
            {
                selected = serde_json::from_value(item)?;
            }
            let mut commit = Commit::default();
            commit
                .guard(RESERVATION, id, rev)
                .guard(HEADER, &hash, existing.revision)
                .put(HEADER, &hash, json!(selected))
                .delete(RESERVATION, id);
            match self.reactor.store().commit(commit).await {
                Err(e) if e.is_conflict() => {
                    let pending = self.reactor.store().get(RESERVATION, id).await?;
                    ensure!(
                        pending.revision == rev && pending.value.is_some(),
                        Error::Missing
                    );
                    continue;
                }
                Err(e) => return Err(e.into()),
                Ok(_) => {
                    return Ok(Upload {
                        hash,
                        reference,
                        header: selected,
                    });
                }
            }
        }
        anyhow::bail!("attachment store busy")
    }
    pub async fn stat(&self, hash: &str) -> Result<Header> {
        validate_hash(hash)?;
        let current = self
            .reactor
            .store()
            .get(HEADER, hash)
            .await?
            .value
            .map(serde_json::from_value::<Header>)
            .transpose()?;
        if let Some(header) = &current
            && header.status == Status::Available
        {
            return Ok(header.clone());
        }
        let now = self.reactor.store().now_ms().await? as i64;
        let mut after = None;
        let mut pending = None;
        loop {
            let page = self
                .reactor
                .store()
                .scan(RESERVATION, "", after.as_deref(), 512)
                .await?;
            let done = page.len() < 512;
            for record in page {
                after = Some(record.key);
                let v: Pending = serde_json::from_value(record.value)?;
                let r = v.reservation;
                #[cfg(feature = "s3")]
                if v.direct
                    && self.direct.is_some()
                    && r.options.client_hash.as_deref() == Some(hash)
                    && let Some(header) = self.finish_direct(&r, record.revision).await?
                {
                    return Ok(header);
                }
                if r.options.client_hash.as_deref() == Some(hash)
                    && parse_millis(&r.expires_at_utc)? > now
                    && pending.is_none()
                {
                    pending = Some(Header {
                        hash: hash.into(),
                        file_name: r.options.file_name,
                        mime_type: r.options.mime_type,
                        extension: r.options.extension,
                        size_bytes: r.options.size_bytes.context("invalid reservation")?,
                        source: "local".into(),
                        status: Status::Pending,
                        created_at_utc: r.created_at_utc.clone(),
                        last_accessed_at_utc: r.created_at_utc,
                        expires_at_utc: Some(r.expires_at_utc),
                    });
                }
            }
            if done {
                return pending.or(current).ok_or(Error::Missing.into());
            }
        }
    }
    /// Host-only bytes. The HTTP adapter separately requires an authorized,
    /// typed document reference on each request, including HEAD.
    pub async fn get(&self, hash: &str) -> Result<(Header, object_store::GetResult)> {
        let mut header = self.stat(hash).await?;
        ensure!(header.status == Status::Available, Error::Missing);
        let object = self.objects.get(&self.location(hash)).await?;
        ensure!(
            object.meta.size == header.size_bytes,
            "attachment size changed"
        );
        header.last_accessed_at_utc = timestamp();
        let record = self.reactor.store().get(HEADER, hash).await?;
        if record.value.is_some_and(|v| v["status"] == "available") {
            let mut commit = Commit::default();
            commit
                .guard(HEADER, hash, record.revision)
                .put(HEADER, hash, json!(header));
            if let Err(e) = self.reactor.store().commit(commit).await
                && !e.is_conflict()
            {
                return Err(e.into());
            }
        }
        Ok((header, object))
    }
    pub async fn evict(&self, hash: &str) -> Result<()> {
        let mut header = self.stat(hash).await?;
        ensure!(header.status == Status::Available, Error::Missing);
        let record = self.reactor.store().get(HEADER, hash).await?;
        header.status = Status::Evicted;
        let mut batch = Commit::default();
        batch
            .guard(HEADER, hash, record.revision)
            .put(HEADER, hash, json!(header));
        self.reactor.store().commit(batch).await?;
        self.objects.delete(&self.location(hash)).await?;
        Ok(())
    }
}
