//! Uploads and downloads whose bytes never reach this server. The host in
//! front of it moves them between the client and the storage. This server
//! decides about each of them with a short order, and nobody else can write or
//! read a file in the storage.
//!
//! The order for an upload counts for one new name, for the size and the digest
//! of its reservation, and once. It is in the store, because this server can
//! sleep or start again before the last byte arrives.
use crate::{
    Error, Header, Pending, RESERVATION, Service, Status, Upload, claims::account, duty::Page,
    reference, validate_hash,
};
use anyhow::{Context, Result, ensure};
use ph_sdk::Subject;
use ph_store::Commit;
use ph_wire::{parse_millis, timestamp};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::{collections::BTreeSet, time::Duration};

pub(crate) const ORDERS: &str = "attachments.orders";
/// The deletions of one step. Each one is a request to the storage.
const DELETIONS: u32 = 32;

/// What the host in front has to do for an answer that has this extension.
#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(
    rename_all = "camelCase",
    rename_all_fields = "camelCase",
    tag = "kind"
)]
pub enum Order {
    /// Store the body of the request under this name, and then report its size
    /// and its digest. The answer to the report is the one for the client.
    Store {
        name: String,
        /// The digest that the client announced, for a check by the storage.
        hash: Option<String>,
        size: Option<u64>,
        /// Read and store no more than this.
        limit: u64,
        /// Report so often that the bytes still move, in milliseconds.
        pause: u64,
        /// End an upload that stands still for so many milliseconds.
        stall: u64,
    },
    /// Send the file with this name as the body of the answer.
    Send { name: String, size: u64 },
}

/// What the host in front tells with a request, as its extension. Nobody else
/// may set it.
#[derive(Clone, Debug, Deserialize)]
#[serde(
    rename_all = "camelCase",
    rename_all_fields = "camelCase",
    tag = "kind"
)]
pub enum Report {
    /// A client asks, and its body stays with the host. It announced this
    /// length.
    Ask { length: Option<u64> },
    /// The bytes of the upload with this name still move.
    Moves { name: String },
    /// All bytes were read, or more than the limit of the order. `stored` is
    /// false if the storage does not have them.
    Done {
        name: String,
        size: u64,
        hash: String,
        stored: bool,
    },
    /// The client left, or its bytes did not move any more.
    Failed { name: String },
}

#[derive(Serialize, Deserialize)]
struct Ordered {
    reservation: String,
    account: String,
    /// What the client announced.
    bytes: u64,
    /// Its bytes are on their way out, so it can no longer become a file.
    #[serde(default)]
    ended: bool,
}

impl Pending {
    /// The metadata of the complete upload.
    pub(crate) fn stored(&self, hash: &str, size: u64, created: Option<String>) -> Header {
        let options = &self.reservation.options;
        let source = if created.is_none() { "local" } else { "sync" };
        let now = timestamp();
        Header {
            hash: hash.to_owned(),
            mime_type: options.mime_type.clone(),
            file_name: options.file_name.clone(),
            extension: options.extension.clone(),
            size_bytes: size,
            status: Status::Available,
            source: source.into(),
            created_at_utc: created.unwrap_or_else(|| now.clone()),
            last_accessed_at_utc: now,
            expires_at_utc: None,
        }
    }
    /// Whether these bytes are the ones that the client announced.
    pub(crate) fn check(&self, size: u64, hash: &str) -> Result<()> {
        let options = &self.reservation.options;
        if let Some(declared) = options.size_bytes
            && declared != size
        {
            let actual = size;
            return Err(Error::SizeMismatch { declared, actual }.into());
        }
        if let Some(claimed) = &options.client_hash
            && claimed != hash
        {
            let (claimed, actual) = (claimed.clone(), hash.to_owned());
            return Err(Error::HashMismatch { claimed, actual }.into());
        }
        Ok(())
    }
}

impl Service {
    /// Let the host in front store the body of an upload.
    pub async fn order_upload(
        &self,
        user: &Subject,
        id: &str,
        length: Option<u64>,
        stall: Duration,
    ) -> Result<Order> {
        ensure!(self.own_names, "this storage takes no orders");
        let (revision, pending) = self.pending(user, id).await?;
        let options = &pending.reservation.options;
        ensure!(
            length.is_none_or(|length| length <= self.max_bytes),
            Error::TooLarge
        );
        if let (Some(actual), Some(declared)) = (length, options.size_bytes)
            && actual != declared
        {
            return Err(Error::SizeMismatch { declared, actual }.into());
        }
        let bytes = length.or(options.size_bytes).unwrap_or(0);
        let account = account(user);
        let limit = match self.counts_bytes(Some(&account)) {
            true => {
                let others = self.ordered(&account).await?;
                self.rest(user, bytes, others).await?.min(self.max_bytes)
            }
            false => self.max_bytes,
        };
        let name = uuid::Uuid::new_v4().to_string();
        let ordered = Ordered {
            reservation: id.to_owned(),
            account,
            bytes,
            ended: false,
        };
        let mut batch = Commit::default();
        batch
            .guard(RESERVATION, id, revision)
            .put(ORDERS, &name, json!(ordered));
        match self.reactor.store().commit(batch).await {
            Err(error) if error.is_conflict() => return Err(Error::Missing.into()),
            result => result?,
        };
        Ok(Order::Store {
            name,
            hash: options.client_hash.clone(),
            size: length.or(options.size_bytes),
            limit,
            pause: (u64::from(self.ttl_seconds) * 1000 / 4).clamp(1000, 60_000),
            stall: stall.as_millis() as u64,
        })
    }
    /// The announced bytes of all open orders, of this account and together.
    async fn ordered(&self, account: &str) -> Result<(u64, u64)> {
        let (mut own, mut all) = (0u64, 0u64);
        self.scan_all(ORDERS, |row| {
            let Ok(order) = serde_json::from_value::<Ordered>(row.value) else {
                return;
            };
            all = all.saturating_add(order.bytes);
            if order.account == account {
                own = own.saturating_add(order.bytes);
            }
        })
        .await?;
        Ok((own, all))
    }
    /// The order with this name and its revision. It must be for this
    /// reservation.
    async fn order(&self, id: &str, name: &str) -> Result<Option<(u64, Ordered)>> {
        let record = self.reactor.store().get(ORDERS, name).await?;
        let Some(value) = record.value else {
            return Ok(None);
        };
        let order: Ordered = serde_json::from_value(value)?;
        ensure!(order.reservation == id, Error::Missing);
        Ok(Some((record.revision, order)))
    }
    /// An upload that still moves keeps its reservation.
    pub async fn keep_order(&self, id: &str, name: &str) -> Result<()> {
        let order = self.order(id, name).await?;
        ensure!(order.is_some_and(|(_, order)| !order.ended), Error::Missing);
        let (revision, mut pending) = self.reserved(id).await?;
        if self.time_left(&pending.reservation).await?.is_short() {
            self.prolong(&mut pending, revision).await?;
        }
        Ok(())
    }
    /// The host in front could not store the upload. The client can try again.
    pub async fn drop_order(&self, id: &str, name: &str) -> Result<()> {
        if self.order(id, name).await?.is_some() {
            self.end_order(name).await?;
        }
        Ok(())
    }
    /// Delete the bytes of an order that did not become a file.
    async fn end_order(&self, name: &str) -> Result<()> {
        let store = self.reactor.store();
        loop {
            let record = store.get(ORDERS, name).await?;
            // The upload was complete, and its bytes belong to a file now.
            let Some(value) = record.value else {
                return Ok(());
            };
            let mut order: Ordered = serde_json::from_value(value)?;
            if order.ended {
                break;
            }
            order.ended = true;
            let mut batch = Commit::default();
            batch
                .guard(ORDERS, name, record.revision)
                .put(ORDERS, name, json!(order));
            match store.commit(batch).await {
                Err(error) if error.is_conflict() => {}
                result => {
                    result?;
                    break;
                }
            }
        }
        // The bytes first, so that a failure leaves the note about them.
        self.blobs.delete(name).await?;
        let mut batch = Commit::default();
        batch.forget(ORDERS, name);
        store.commit(batch).await?;
        Ok(())
    }
    /// A reservation that is still open, for the order that it has.
    async fn reserved(&self, id: &str) -> Result<(u64, Pending)> {
        let record = self.reactor.store().get(RESERVATION, id).await?;
        let pending: Pending = serde_json::from_value(record.value.ok_or(Error::Missing)?)?;
        let now = self.reactor.store().now_ms().await? as i64;
        let end = parse_millis(&pending.reservation.expires_at_utc)?;
        ensure!(end > now, Error::Missing);
        Ok((record.revision, pending))
    }
    /// The upload is complete. It becomes a file only if it is the one that the
    /// reservation announced. The host may repeat a report without an answer.
    pub async fn settle_order(
        &self,
        id: &str,
        name: &str,
        size: u64,
        hash: &str,
        stored: bool,
    ) -> Result<Upload> {
        validate_hash(hash)?;
        let Some((order, ordered)) = self.order(id, name).await? else {
            // The host in front did not get the first answer, or the order
            // ended before the last byte came.
            if !self.is_known(name).await? {
                self.blobs.delete(name).await?;
            }
            let header = self.stat(hash).await?;
            ensure!(header.status == Status::Available, Error::Missing);
            return Ok(Upload {
                hash: hash.to_owned(),
                reference: reference(hash)?,
                header,
            });
        };
        let result = async {
            ensure!(!ordered.ended, Error::Missing);
            let (revision, pending) = self.reserved(id).await?;
            ensure!(size <= self.max_bytes, Error::TooLarge);
            if self.counts_bytes(Some(&account(&pending.owner))) {
                self.rest(&pending.owner, size, (0, 0)).await?;
            }
            pending.check(size, hash)?;
            ensure!(stored, "the storage did not take the upload");
            let header = pending.stored(hash, size, None);
            self.register(&pending, revision, header, name, Some(order))
                .await
        }
        .await;
        if result.is_err()
            && let Err(error) = self.end_order(name).await
        {
            tracing::warn!(name, "the bytes of a refused upload remain: {error:#}");
        }
        result
    }
    /// Let the host in front send the file. The caller must have checked that
    /// the client may read it.
    pub async fn order_download(&self, hash: &str) -> Result<(Header, Order)> {
        let header = self.stat(hash).await?;
        ensure!(header.status == Status::Available, Error::Missing);
        let order = Order::Send {
            name: self.place(hash).await?,
            size: header.size_bytes,
        };
        Ok((self.touch(header).await?, order))
    }
    /// Remove what is left of uploads that lost their reservation.
    pub(crate) async fn sweep_orders(&self, after: Option<String>, rows: u32) -> Result<Page> {
        let store = self.reactor.store();
        let rows = rows.min(DELETIONS);
        let page = store.scan(ORDERS, "", after.as_deref(), rows).await?;
        let result = Page::of(&page, rows);
        let mut orders = vec![];
        for row in page {
            let order: Ordered = serde_json::from_value(row.value).context("invalid order")?;
            orders.push((row.key, order.reservation));
        }
        let ids: Vec<_> = orders.iter().map(|(_, id)| id.as_str()).collect();
        let open = store.lookup(RESERVATION, &ids).await?;
        let open: BTreeSet<_> = open.into_iter().map(|row| row.key).collect();
        for (name, id) in &orders {
            if !open.contains(id) {
                self.end_order(name).await?;
            }
        }
        Ok(result)
    }
}
