//! Switchboard attachment reservations, integrity-checked streaming writes
//! and content-addressed storage. A hash identifies bytes, never a read grant.
mod archive;
pub use archive::is_unusable;
mod blobs;
pub use blobs::{Blobs, Listed, Memory, Opened, Removed, Writer};
mod claims;
mod duty;
#[cfg(feature = "native")]
mod folder;
#[cfg(feature = "routes")]
mod http;
mod moves;
pub use moves::{FilePlace, Named, UPLOADS};
mod objects;
mod orders;
pub use orders::{Order, Report};
#[cfg(feature = "routes")]
mod packages;
#[cfg(feature = "routes")]
pub use packages::{PackageAttachments, Streams};
mod parts;
mod places;
pub use places::NAMES;
mod progress;
pub use progress::Progress;
mod references;
mod replica;
mod s3;
pub use replica::{Replica, TransferMode, TransferReport};
pub use s3::S3Config;
mod transfer;
mod unused;
mod usage;
use anyhow::{Context, Result, ensure};
use bytes::Bytes;
use futures::{Stream, StreamExt};

#[cfg(feature = "routes")]
pub use http::{Routes, router};
pub use object_store;
use object_store::ObjectStore;
use objects::Objects;
use ph_rt::time::Instant;
use ph_sdk::{Reactor, Subject, reactor::PURGED};
use ph_store::Commit;
use ph_wire::{millis_iso, parse_millis, timestamp, validate_name};
pub use references::DownloadSigner;
use serde::{Deserialize, Serialize};
use serde_json::json;
use sha2::{Digest, Sha256};
use std::{
    sync::{Arc, atomic::Ordering::SeqCst},
    time::Duration,
};
pub use transfer::{Fetch, Remote};

/// A download writes the time of the last use again after so many milliseconds.
const TOUCH: i64 = 60 * 60 * 1000;
/// The MiB for the parts of all uploads to a bucket together, without the last
/// places. A smaller number than 10 has no effect.
pub const UPLOAD_MEMORY_MB: u32 = 80;
const HEADER: &str = "attachments.metadata";
const RESERVATION: &str = "attachments.reservations";
/// The account that stored a file first.
const OWNERS: &str = "attachments.owners";

use ph_attachment_core::validate_hash;
pub use ph_attachment_core::{
    Error, Header, Options, Reservation, Room, Status, Upload, hash, parse_ref, reference,
};

/// The bytes that all callers without an account can store, if nobody sets
/// another number.
pub const ANONYMOUS_BYTES: u64 = 1024 * 1024 * 1024;

#[derive(Clone, Serialize, Deserialize)]
struct Pending {
    owner: Subject,
    reservation: Reservation,
    #[serde(default)]
    direct: bool,
    /// The drive of the request, on a server of several objects. The options
    /// need not name a document.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    drive: Option<String>,
    /// Until then somebody checks the file that came to the bucket.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    checked_until: Option<i64>,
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
/// Where the bytes of an upload come from.
struct Source<'a> {
    /// The size of the body, if that is certain.
    length: Option<u64>,
    /// For a file from another server: when it was created there, and its place.
    copy: Option<(&'a str, Option<&'a parts::Copy>)>,
    /// Hears that the upload waits for its turn and others have theirs.
    moves: &'a (dyn Fn() + Send + Sync),
}
#[derive(Clone)]
pub struct Service {
    reactor: Reactor,
    files: ph_attachment_core::Files,
    blobs: Arc<dyn Blobs>,
    /// The storage does not find a file by its content.
    own_names: bool,
    erased: Arc<tokio::sync::Notify>,
    /// See `follow_erasures`.
    follows: Arc<std::sync::atomic::AtomicBool>,
    /// Goes up when a file becomes available here or stops to be.
    changes: Arc<std::sync::atomic::AtomicU64>,
    staging_failed: Arc<std::sync::atomic::AtomicBool>,
    due: duty::Due,
    #[cfg(feature = "s3")]
    direct: Option<s3::direct::Direct>,
    replication: Arc<std::sync::Mutex<std::collections::BTreeMap<String, TransferReport>>>,
    fetching: Arc<std::sync::atomic::AtomicUsize>,
    claimed: Arc<tokio::sync::OnceCell<()>>,
    admission: Arc<[tokio::sync::Mutex<()>; 32]>,
    uploading: usage::Uploading,
    parts: parts::Memory,
    counted: Arc<tokio::sync::OnceCell<()>>,
    counting: Arc<tokio::sync::Mutex<()>>,
    pub max_bytes: u64,
    pub ttl_seconds: u32,
    /// Reservations that one account can have open, or 0 for any number.
    pub max_open_reservations: u32,
    /// Bytes that the files of one account can have, or 0 for any number.
    pub max_account_bytes: u64,
    /// Bytes that all callers without an account can have together, or 0 for
    /// any number.
    pub max_anonymous_bytes: u64,
    /// Bytes that all files can have, or 0 for any number.
    pub max_total_bytes: u64,
    /// Days until a file that no document uses is removed, or 0 for never.
    pub unused_days: u32,
    /// Days until the bytes of a removed file go, if the storage has names of
    /// its own. The bytes of an erased document go at once.
    pub kept_days: u32,
}

impl Service {
    pub fn uses_direct_uploads(&self) -> bool {
        #[cfg(feature = "s3")]
        return self.direct.is_some();
        #[cfg(not(feature = "s3"))]
        false
    }
    /// Files that are found by their content, so servers can share `objects`.
    pub fn new(reactor: Reactor, objects: Arc<dyn ObjectStore>) -> Self {
        Self::over(reactor, Arc::new(Objects::new(objects)))
    }
    /// Files in the bucket of another service. All uploads together have a limit
    /// for the parts that the bucket does not have yet. Do not use this for a
    /// store that keeps its files in the memory of this process.
    pub fn bucket(reactor: Reactor, objects: Arc<dyn ObjectStore>) -> Self {
        let mut objects = Objects::new(objects);
        objects.bucket = true;
        Self::over(reactor, Arc::new(objects))
    }
    /// The MiB that all uploads to a bucket share, [`UPLOAD_MEMORY_MB`] without
    /// this. Uploads that run keep the memory that they have.
    pub fn share_upload_memory(&mut self, mib: u32) {
        self.parts = parts::Memory::new(mib);
    }
    /// Files in any storage.
    pub fn over(reactor: Reactor, blobs: Arc<dyn Blobs>) -> Self {
        Self {
            files: ph_attachment_core::Files::new(reactor.clone()),
            reactor,
            own_names: blobs.place(&"0".repeat(64)).is_none(),
            erased: Default::default(),
            follows: Default::default(),
            changes: Default::default(),
            blobs,
            staging_failed: Default::default(),
            due: Default::default(),
            #[cfg(feature = "s3")]
            direct: None,
            replication: Default::default(),
            fetching: Default::default(),
            claimed: Default::default(),
            admission: Default::default(),
            uploading: Default::default(),
            parts: parts::Memory::new(UPLOAD_MEMORY_MB),
            counted: Default::default(),
            counting: Default::default(),
            max_bytes: 256 * 1024 * 1024,
            ttl_seconds: 3600,
            max_open_reservations: 1000,
            max_account_bytes: 0,
            max_anonymous_bytes: ANONYMOUS_BYTES,
            max_total_bytes: 0,
            unused_days: 0,
            kept_days: 0,
        }
    }
    pub fn memory(reactor: Reactor) -> Self {
        Self::over(reactor, Arc::new(Memory::default()))
    }
    #[cfg(feature = "s3")]
    pub fn s3(reactor: Reactor, bucket: &str) -> Result<Self> {
        use object_store::{ClientConfigKey, aws};
        ph_http::use_ring();
        let mut store = aws::AmazonS3Builder::from_env().with_bucket_name(bucket);
        // The environment can have a time of its own.
        let idle = aws::AmazonS3ConfigKey::Client(ClientConfigKey::PoolIdleTimeout);
        if store.get_config_value(&idle).is_none() {
            store = store.with_config(idle, format!("{:?}", ph_http::IDLE));
        }
        Ok(Self::bucket(reactor, Arc::new(store.build()?)))
    }
    pub async fn reserve(&self, user: &Subject, options: Options) -> Result<Reservation> {
        self.reserve_inner(user, options, true, false, None).await
    }
    async fn reserve_inner(
        &self,
        user: &Subject,
        mut options: Options,
        disclose: bool,
        direct: bool,
        drive: Option<String>,
    ) -> Result<Reservation> {
        options.validate()?;
        ensure!(
            !direct || options.client_hash.is_some(),
            Error::Invalid("An upload to S3 needs clientHash and sizeBytes in its reservation")
        );
        ensure!(
            options.size_bytes.is_none_or(|n| n <= self.max_bytes),
            Error::TooLarge
        );
        let entering = self.reactor.enter([UPLOADS.to_owned()])?;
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
            // The next edit can name it, also after its drive moved.
            if entering.is_some() {
                self.touch(self.stat(claim).await?).await?;
            }
            return Err(Error::AlreadyExists(reference(claim)?).into());
        }
        let mut room = self.room(user).await?;
        if direct && self.counts_bytes(Some(&claims::account(user))) {
            // This server does not see the bytes of these uploads.
            room.take(self.announced_bytes(user).await?)?;
        }
        room.take(options.size_bytes.unwrap_or(0))?;
        drop(room);
        let now = self.reactor.store().now_ms().await? as i64;
        let expires = now + i64::from(self.ttl_seconds) * 1000;
        let reservation = Reservation {
            reservation_id: uuid::Uuid::new_v4().to_string(),
            reference: options.client_hash.as_deref().map(reference).transpose()?,
            created_at_utc: millis_iso(now)?,
            expires_at_utc: millis_iso(expires)?,
            options,
        };
        let pending = Pending {
            owner: user.clone(),
            direct,
            drive,
            checked_until: None,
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
        // Nobody tells this server about the end of a direct upload.
        self.due.expires(if direct { now } else { expires }, now);
        Ok(pending.reservation)
    }
    async fn pending(&self, user: &Subject, id: &str) -> Result<(u64, Pending)> {
        // The store refuses such a key, and no reservation can have it.
        validate_name(id).map_err(|_| Error::Missing)?;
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
    /// Whether an upload with this reservation is open here, whoever may use it.
    pub async fn has_reservation(&self, id: &str) -> Result<bool> {
        if validate_name(id).is_err() {
            return Ok(false);
        }
        let record = self.reactor.store().get(RESERVATION, id).await?;
        Ok(record.value.is_some())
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
        let source = Source {
            length: None,
            copy: None,
            moves: &|| {},
        };
        self.ingest(user, id, body, source).await
    }
    async fn ingest(
        &self,
        user: &Subject,
        id: &str,
        body: impl Stream<Item = Result<Bytes>> + Send,
        source: Source<'_>,
    ) -> Result<Upload> {
        let (mut rev, mut pending) = self.pending(user, id).await?;
        if pending.direct {
            // This server sees the bytes now, so they count only once.
            pending.direct = false;
            rev = self.prolong(&mut pending, rev).await?;
        }
        let mut left = self.time_left(&pending.reservation).await?;
        let mut room = self.room(user).await?;
        let size = pending.reservation.options.size_bytes;
        let mut writer = self.blobs.begin(size).await?;
        let mut total = 0u64;
        let mut digest = Sha256::new();
        let (created, copy) = source.copy.unzip();
        let mut parts = match &copy {
            _ if !self.blobs.collects() => None,
            Some(copy) => copy.map(|copy| copy.parts(user)),
            None => Some(self.parts.upload(user, source.length)),
        };
        let mut ahead = None;
        futures::pin_mut!(body);
        let write = async {
            loop {
                let next = match (ahead.take(), &mut parts) {
                    (Some(next), _) => next,
                    (None, Some(parts)) => parts.next(body.next()).await?,
                    (None, None) => body.next().await,
                };
                let end = next.is_none();
                let mut chunk = next.transpose()?.unwrap_or_default();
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
                let Some(parts) = &mut parts else {
                    if end {
                        break;
                    }
                    writer.append(chunk).await?;
                    continue;
                };
                loop {
                    let block = match parts.split(&mut chunk) {
                        None if end => parts.rest(),
                        block => block,
                    };
                    let Some(block) = block else { break };
                    let (began, mut taken) = (Instant::now(), self.parts.taken());
                    let held = parts.hold(block);
                    futures::pin_mut!(held);
                    let block = loop {
                        tokio::select! {
                            biased;
                            block = &mut held => break block?,
                            // The client can go away meanwhile.
                            next = body.next(), if !end && ahead.is_none() => match next {
                                Some(Err(error)) => return Err(error),
                                next => ahead = Some(next),
                            },
                            () = ph_rt::time::sleep(parts::LOOK) => {
                                // Nobody can see whether the client is still
                                // there, so its time does not wait for ever.
                                let before = std::mem::replace(&mut taken, self.parts.taken());
                                if before != taken && began.elapsed() < parts::PATIENCE {
                                    (source.moves)();
                                }
                                if left.is_short() {
                                    rev = self.prolong(&mut pending, rev).await?;
                                    left = self.time_left(&pending.reservation).await?;
                                }
                            }
                        }
                    };
                    writer.append(block).await?;
                }
                if end {
                    break;
                }
            }
            let hash = hex::encode(digest.finalize());
            pending.check(total, &hash)?;
            let r = &pending.reservation;
            ensure!(
                parse_millis(&r.expires_at_utc)? > self.reactor.store().now_ms().await? as i64,
                Error::Missing
            );
            Ok::<_, anyhow::Error>(hash)
        }
        .await;
        // The blocks at the storage keep their places, and the end needs none.
        drop(parts);
        let hash = match write {
            Ok(hash) => hash,
            Err(error) => {
                writer.abort().await;
                return Err(error);
            }
        };
        let name = writer.finish(&hash).await?;
        let header = pending.stored(&hash, total, created.map(str::to_owned));
        self.publish(&pending, rev, header, &name).await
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
    /// `name` is where the storage has the bytes.
    async fn publish(
        &self,
        pending: &Pending,
        rev: u64,
        header: Header,
        name: &str,
    ) -> Result<Upload> {
        let hash = header.hash.clone();
        let result = self.register(pending, rev, header, name, None).await;
        // The bytes have their place already, but nothing refers to them.
        if result.is_err()
            && let Err(error) = self.take_back(&hash, name).await
        {
            tracing::warn!(hash, "the bytes of a refused upload remain: {error:#}");
        }
        result
    }
    /// Whether this download is for a document that somebody erased meanwhile.
    async fn is_late(
        &self,
        pending: &Pending,
        header: &Header,
        commit: &mut Commit,
    ) -> Result<bool> {
        let document = pending.reservation.options.document_id.as_deref();
        let Some(id) = document.filter(|_| header.source == "sync" && self.follows.load(SeqCst))
        else {
            return Ok(false);
        };
        if self.reactor.store().is_purged(id).await? {
            return Ok(true);
        }
        commit.guard(PURGED, id, 0);
        Ok(false)
    }
    /// `order` is the revision of the order that brought the bytes.
    async fn register(
        &self,
        pending: &Pending,
        rev: u64,
        header: Header,
        name: &str,
        order: Option<u64>,
    ) -> Result<Upload> {
        let id = &pending.reservation.reservation_id;
        let hash = header.hash.clone();
        // A drive that moves takes the files along, so none may come late.
        let _entering = match &*header.source {
            "local" => self.reactor.enter([UPLOADS.to_owned()])?,
            _ => None,
        };
        let reference = reference(&hash)?;
        // Uploads to this server take turns at the sums instead of repeating
        // their commits.
        let account = claims::account(&pending.owner);
        let _turn = match self.counts_bytes(Some(&account)) {
            true => Some(self.counting.lock().await),
            false => None,
        };
        for _ in 0..8 {
            let existing = self.reactor.store().get(HEADER, &hash).await?;
            ensure!(self.blobs.exists(name).await?, "attachment store busy");
            let mut commit = Commit::default();
            let mut selected = header.clone();
            let (mut spare, mut late) = (false, false);
            if let Some(item) = existing.value
                && item["status"] == "available"
            {
                selected = serde_json::from_value(item)?;
                spare = self.own_names && self.is_stored(&selected).await?;
                if !spare {
                    self.settle_place(&mut commit, &hash, name).await?;
                }
            } else {
                self.count(&mut commit, &pending.owner, &header).await?;
                self.settle_place(&mut commit, &hash, name).await?;
                late = self.is_late(pending, &header, &mut commit).await?;
            }
            if late {
                let store = self.reactor.store().as_ref();
                unused::note_erased(store, &mut commit, &hash).await?;
            } else {
                self.start_again(&mut commit, &hash).await?;
            }
            commit
                .guard(RESERVATION, id, rev)
                .guard(HEADER, &hash, existing.revision)
                .put(HEADER, &hash, json!(selected));
            pending.remove(&mut commit);
            if let Some(order) = order {
                commit
                    .guard(orders::ORDERS, name, order)
                    .forget(orders::ORDERS, name);
            }
            match self.reactor.store().commit(commit).await {
                Err(e) if e.is_conflict() => {
                    let pending = self.reactor.store().get(RESERVATION, id).await?;
                    ensure!(
                        pending.revision == rev && pending.value.is_some(),
                        Error::Missing
                    );
                    if let Some(order) = order {
                        let current = self.reactor.store().get(orders::ORDERS, name).await?;
                        ensure!(current.revision == order, Error::Missing);
                    }
                    continue;
                }
                Err(e) => return Err(e.into()),
                Ok(_) => {
                    self.changed();
                    if late {
                        self.due.at_once();
                        self.erased.notify_one();
                    }
                    if spare {
                        // The sweep finds it if this fails.
                        let _ = self.blobs.delete(name).await;
                    }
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
    pub async fn get(&self, hash: &str) -> Result<(Header, Opened)> {
        let header = self.stat(hash).await?;
        ensure!(header.status == Status::Available, Error::Missing);
        let name = self.place(hash).await?;
        let object = self.blobs.open(&name, None).await?;
        let object = object.with_context(|| format!("the file {name} is not in the storage"))?;
        let (size, stored) = (header.size_bytes, object.size);
        ensure!(
            stored == size,
            "the file {name} has {stored} bytes in the storage, and it had {size} when it was stored"
        );
        // Nothing needs the exact time, and each one is a write. An imported
        // store can have a time that nobody can read, and this corrects it.
        let now = parse_millis(&timestamp())?;
        let last = parse_millis(&header.last_accessed_at_utc);
        let header = match last.is_ok_and(|last| (0..TOUCH).contains(&(now - last))) {
            true => header,
            false => self.touch(header).await?,
        };
        Ok((header, object))
    }
    /// Note that somebody reads the file.
    async fn touch(&self, mut header: Header) -> Result<Header> {
        let hash = &header.hash.clone();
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
        Ok(header)
    }
    /// Delete the files of a document together with it, unless somebody else
    /// uses them. Call this before the first erasure. The next pass of the
    /// duties or of [`Service::remove_unused`] then deletes the files.
    pub fn follow_erasures(&self) {
        self.follows.store(true, SeqCst);
        let watcher = places::Erasures::new(self);
        self.reactor.watch_erasures(Arc::new(watcher));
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
        let name = self.place(hash).await?;
        self.leave_place(&mut batch, hash, &name, false).await?;
        self.reactor.store().commit(batch).await?;
        self.changed();
        self.discard(hash, &name, false).await
    }
    fn changed(&self) {
        self.changes
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }
}
