//! Switchboard attachment reservations, integrity-checked streaming writes
//! and content-addressed storage. A hash identifies bytes, never a read grant.
mod archive;
pub use archive::is_unusable;
mod claims;
mod folder;
pub use folder::{create_private, is_open_to_others, open_folder_warning};
mod http;
mod packages;
pub use packages::{PackageAttachments, Streams};
mod progress;
pub use progress::Progress;
mod references;
mod replica;
mod s3;
pub use replica::{Replica, TransferMode, TransferReport};
pub use s3::S3Config;
mod staging;
mod transfer;
mod unused;
mod usage;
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
use std::{
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::io::AsyncWriteExt;
pub use transfer::{Fetch, Remote};

const HEADER: &str = "attachments.metadata";
const RESERVATION: &str = "attachments.reservations";
/// The account that stored a file first.
const OWNERS: &str = "attachments.owners";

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
/// How long a reservation lasts, by the clock of this server.
struct TimeLeft {
    since: Instant,
    time: Duration,
    full: Duration,
}
impl TimeLeft {
    fn is_short(&self) -> bool {
        self.time.saturating_sub(self.since.elapsed()) < self.full / 2
    }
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
    claimed: Arc<tokio::sync::OnceCell<()>>,
    admission: Arc<[tokio::sync::Mutex<()>; 32]>,
    uploading: usage::Uploading,
    counted: Arc<tokio::sync::OnceCell<()>>,
    counting: Arc<tokio::sync::Mutex<()>>,
    pub max_bytes: u64,
    pub ttl_seconds: u32,
    /// Reservations that one account can have open, or 0 for any number.
    pub max_open_reservations: u32,
    /// Bytes that the files of one account can have, or 0 for any number.
    pub max_account_bytes: u64,
    /// Bytes that all files can have, or 0 for any number.
    pub max_total_bytes: u64,
    /// Days until a file that no document uses is removed, or 0 for never.
    pub unused_days: u32,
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
            claimed: Default::default(),
            admission: Default::default(),
            uploading: Default::default(),
            counted: Default::default(),
            counting: Default::default(),
            max_bytes: 256 * 1024 * 1024,
            ttl_seconds: 3600,
            max_open_reservations: 1000,
            max_account_bytes: 0,
            max_total_bytes: 0,
            unused_days: 0,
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
                Ok(h) if h.status == Status::Available && self.promise(claim).await? => {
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
            && self.promise(claim).await?
        {
            return Err(Error::AlreadyExists(reference(claim)?).into());
        }
        let mut room = self.room(user).await?;
        if direct && self.counts_bytes() {
            // This server does not see the bytes of these uploads.
            room.take(self.announced_bytes(user).await?)?;
        }
        room.take(options.size_bytes.unwrap_or(0))?;
        drop(room);
        let now = self.reactor.store().now_ms().await? as i64;
        let reservation = Reservation {
            reservation_id: uuid::Uuid::new_v4().to_string(),
            reference: options.client_hash.as_deref().map(reference).transpose()?,
            created_at_utc: millis_iso(now)?,
            expires_at_utc: millis_iso(now + i64::from(self.ttl_seconds) * 1000)?,
            options,
        };
        let pending = Pending {
            owner: user.clone(),
            direct,
            reservation,
        };
        let id = &pending.reservation.reservation_id;
        let mut commit = Commit::default();
        commit.guard(RESERVATION, id, 0);
        pending.save(&mut commit);
        #[cfg(feature = "s3")]
        if direct {
            let expires = &pending.reservation.expires_at_utc;
            commit.put(s3::direct::CLEANUP, id, json!(expires));
        }
        self.admit(&pending, commit).await?;
        Ok(pending.reservation)
    }
    async fn pending(&self, user: &Subject, id: &str) -> Result<(u64, Pending)> {
        let record = self.reactor.store().get(RESERVATION, id).await?;
        let stored: Pending = serde_json::from_value(record.value.ok_or(Error::Missing)?)?;
        ensure!(
            stored.owner == *user
                && parse_millis(&stored.reservation.expires_at_utc)?
                    > self.reactor.store().now_ms().await? as i64,
            Error::Missing
        );
        Ok((record.revision, stored))
    }
    pub async fn reservation(&self, user: &Subject, id: &str) -> Result<Reservation> {
        Ok(self.pending(user, id).await?.1.reservation)
    }
    pub async fn cancel(&self, user: &Subject, id: &str) -> Result<()> {
        let (revision, pending) = self.pending(user, id).await?;
        let mut commit = Commit::default();
        commit.guard(RESERVATION, id, revision);
        pending.remove(&mut commit);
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
            self.claim_page(&page).await?;
            for record in page {
                after = Some(record.key.clone());
                let pending: Pending = serde_json::from_value(record.value)?;
                #[cfg(feature = "s3")]
                if pending.direct
                    && self.direct.is_some()
                    && self
                        .finish_direct(&pending, record.revision)
                        .await?
                        .is_some()
                {
                    count += 1;
                    continue;
                }
                if parse_millis(&pending.reservation.expires_at_utc)? <= now {
                    let mut commit = Commit::default();
                    commit.guard(RESERVATION, &record.key, record.revision);
                    pending.remove(&mut commit);
                    match self.reactor.store().commit(commit).await {
                        Err(e) if e.is_conflict() => continue,
                        Err(e) => return Err(e.into()),
                        Ok(_) => count += 1,
                    }
                }
            }
            if done {
                self.sweep_claims(now).await?;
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
        let (mut rev, mut pending) = self.pending(user, id).await?;
        let mut left = self.time_left(&pending.reservation).await?;
        let mut room = self.room(user).await?;
        let mut staged = self.stage();
        let staging = staged.path.clone();
        let mut writer = self.writer(&staged);
        let mut total = 0u64;
        let mut digest = Sha256::new();
        futures::pin_mut!(body);
        let write = async {
            while let Some(chunk) = body.next().await {
                let chunk = chunk?;
                if left.is_short() {
                    rev = self.prolong(&mut pending, rev).await?;
                    left = self.time_left(&pending.reservation).await?;
                }
                total = total
                    .checked_add(chunk.len() as u64)
                    .ok_or(Error::TooLarge)?;
                ensure!(total <= self.max_bytes, Error::TooLarge);
                room.take(chunk.len() as u64)?;
                digest.update(&chunk);
                writer.put(chunk).await?;
                staged.touch().await;
            }
            let hash = hex::encode(digest.finalize());
            let r = &pending.reservation;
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
        let r = &pending.reservation;
        let source = if created.is_none() { "local" } else { "sync" };
        let now = timestamp();
        let header = Header {
            hash: hash.clone(),
            mime_type: r.options.mime_type.clone(),
            file_name: r.options.file_name.clone(),
            extension: r.options.extension.clone(),
            size_bytes: total,
            status: Status::Available,
            source: source.into(),
            created_at_utc: created.unwrap_or_else(|| now.clone()),
            last_accessed_at_utc: now,
            expires_at_utc: None,
        };
        self.publish(&pending, rev, header).await
    }
    async fn time_left(&self, r: &Reservation) -> Result<TimeLeft> {
        let now = self.reactor.store().now_ms().await? as i64;
        let end = parse_millis(&r.expires_at_utc)?;
        Ok(TimeLeft {
            since: Instant::now(),
            time: Duration::from_millis(end.saturating_sub(now).max(0) as u64),
            full: Duration::from_secs(self.ttl_seconds.into()),
        })
    }
    /// An upload that still moves keeps its reservation.
    async fn prolong(&self, pending: &mut Pending, rev: u64) -> Result<u64> {
        let store = self.reactor.store();
        let id = pending.reservation.reservation_id.clone();
        let end = store.now_ms().await? as i64 + i64::from(self.ttl_seconds) * 1000;
        pending.reservation.expires_at_utc = millis_iso(end)?;
        let mut commit = Commit::default();
        commit.guard(RESERVATION, &id, rev);
        pending.save(&mut commit);
        match store.commit(commit).await {
            // It was cancelled, or another upload finished it.
            Err(e) if e.is_conflict() => Err(Error::Missing.into()),
            receipt => receipt?.revisions.first().copied().context("no revision"),
        }
    }
    async fn publish(&self, pending: &Pending, rev: u64, header: Header) -> Result<Upload> {
        let hash = header.hash.clone();
        let result = self.register(pending, rev, header).await;
        // The bytes have their place already, but nothing refers to them.
        if result.is_err()
            && let Err(error) = self.take_back(&hash).await
        {
            tracing::warn!(hash, "the bytes of a refused upload remain: {error:#}");
        }
        result
    }
    async fn register(&self, pending: &Pending, rev: u64, header: Header) -> Result<Upload> {
        let id = &pending.reservation.reservation_id;
        let hash = header.hash.clone();
        let reference = reference(&hash)?;
        // Uploads to this server take turns at the sums instead of repeating
        // their commits.
        let _turn = match self.counts_bytes() {
            true => Some(self.counting.lock().await),
            false => None,
        };
        for _ in 0..8 {
            let existing = self.reactor.store().get(HEADER, &hash).await?;
            self.ensure_stored(&hash).await?;
            let mut commit = Commit::default();
            let mut selected = header.clone();
            if let Some(item) = existing.value
                && item["status"] == "available"
            {
                selected = serde_json::from_value(item)?;
            } else {
                self.count(&mut commit, &pending.owner, &header).await?;
            }
            self.start_again(&mut commit, &hash).await?;
            commit
                .guard(RESERVATION, id, rev)
                .guard(HEADER, &hash, existing.revision)
                .put(HEADER, &hash, json!(selected));
            pending.remove(&mut commit);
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
        let announced = self.announced(hash).await?;
        announced.or(current).ok_or(Error::Missing.into())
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
        self.discount(&mut batch, &header).await?;
        self.reactor.store().commit(batch).await?;
        self.objects.delete(&self.location(hash)).await?;
        Ok(())
    }
}
