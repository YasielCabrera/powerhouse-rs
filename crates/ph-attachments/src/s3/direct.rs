//! Only reservation-scoped staging keys receive untrusted writes. A successful
//! PUT has no Switchboard callback, so reads, retries and the background sweep
//! settle reservations by validating the bytes before publishing metadata.
use super::{ACCESS, S3Config, SECRET, required};
use crate::{
    Error, HEADER, Header, Path, Pending, RESERVATION, Reservation, Service, Status, archive,
};
use anyhow::{Context, Result, ensure};
use axum::http::{Method, header};
use base64::{Engine, engine::general_purpose::STANDARD};
use object_store::{
    ObjectStoreExt,
    aws::{AmazonS3, AmazonS3Builder},
    prefix::PrefixStore,
    signer::{SignedUrlOptions, Signer},
};
use ph_store::Commit;
use ph_wire::{millis_iso, parse_millis, timestamp};
use serde_json::{Value, json};
use std::{sync::Arc, time::Duration};

pub(crate) const CLEANUP: &str = "attachments.incoming";
#[derive(Clone)]
pub(crate) struct Direct {
    store: AmazonS3,
    prefix: String,
}
fn incoming(id: &str) -> Path {
    Path::from(format!("incoming/{id}"))
}

impl Direct {
    fn key(&self, path: &Path) -> Path {
        Path::from(format!("{}/{}", self.prefix, path))
    }
    pub(crate) async fn upload(&self, r: &Reservation, ttl: u32) -> Result<Value> {
        let hash = r
            .options
            .client_hash
            .as_deref()
            .context("missing S3 checksum")?;
        let checksum = STANDARD.encode(hex::decode(hash)?);
        let mime = &r.options.mime_type;
        let options = SignedUrlOptions::new()
            .with_signed_header(header::CONTENT_TYPE, mime.parse()?)
            .with_signed_header(
                header::HeaderName::from_static("x-amz-checksum-sha256"),
                checksum.parse()?,
            );
        let url = self
            .store
            .signed_url_opts(
                Method::PUT,
                &self.key(&incoming(&r.reservation_id)),
                Duration::from_secs(ttl.into()),
                &options,
            )
            .await
            .map_err(|_| anyhow::anyhow!("could not sign S3 upload"))?;
        Ok(
            json!({"kind":"presigned-put","method":"PUT","headers":{"content-type":mime,"x-amz-checksum-sha256":checksum},"url":url.as_str(),"expiresAtUtc":r.expires_at_utc}),
        )
    }
    pub(crate) async fn download(&self, path: &Path, ttl: u64) -> Result<Value> {
        let expires = millis_iso(parse_millis(&timestamp())? + i64::try_from(ttl)? * 1000)?;
        let url = self
            .store
            .signed_url(Method::GET, &self.key(path), Duration::from_secs(ttl))
            .await
            .map_err(|_| anyhow::anyhow!("could not sign S3 download"))?;
        Ok(
            json!({"kind":"presigned-get","method":"GET","headers":{},"url":url.as_str(),"expiresAtUtc":expires}),
        )
    }
}
impl Service {
    pub fn s3_with_config(
        reactor: ph_sdk::Reactor,
        bucket: &str,
        config: &S3Config,
    ) -> Result<Self> {
        config.validate(bucket)?;
        let env = |key: &str| std::env::var(key).ok();
        let endpoint = config.url(bucket)?;
        let store = AmazonS3Builder::new()
            .with_region(&config.region)
            .with_bucket_name(bucket)
            .with_access_key_id(required(&env, ACCESS)?)
            .with_secret_access_key(required(&env, SECRET)?)
            .with_allow_http(endpoint.scheme() == "http")
            .with_virtual_hosted_style_request(!config.path_style(bucket, &endpoint))
            .with_endpoint(endpoint.as_str().trim_end_matches('/'))
            .build()
            .map_err(|_| anyhow::anyhow!("could not initialize S3 storage"))?;
        let prefix = config.prefix.clone();
        let mut s = Self::new(
            reactor,
            Arc::new(PrefixStore::new(store.clone(), prefix.as_str())),
        );
        s.direct = Some(Direct { store, prefix });
        Ok(s)
    }

    pub(crate) async fn finish_direct(
        &self,
        pending: &Pending,
        revision: u64,
    ) -> Result<Option<Header>> {
        let r = &pending.reservation;
        let kind = &r.options;
        let hash = kind.client_hash.as_deref().ok_or(Error::Invalid)?;
        let size = kind.size_bytes.ok_or(Error::Invalid)?;
        ensure!(size <= self.max_bytes, Error::TooLarge);
        let id = &r.reservation_id;
        let path = incoming(id);
        let object = match self.objects.get(&path).await {
            Ok(found) => found,
            Err(object_store::Error::NotFound { .. }) => return Ok(None),
            Err(_) => anyhow::bail!("could not read S3 reservation"),
        };
        let header = Header {
            hash: hash.to_owned(),
            mime_type: kind.mime_type.clone(),
            file_name: kind.file_name.clone(),
            extension: kind.extension.clone(),
            size_bytes: size,
            status: Status::Available,
            source: "local".into(),
            created_at_utc: r.created_at_utc.clone(),
            last_accessed_at_utc: timestamp(),
            expires_at_utc: None,
        };
        let store = self.reactor.store();
        // Some S3-compatible providers do not enforce the checksum header.
        // A bad upload must not keep other reservations from being settled.
        let refuse = async || {
            let mut batch = Commit::default();
            batch.guard(RESERVATION, id, revision);
            pending.remove(&mut batch);
            if let Err(e) = store.commit(batch).await
                && !e.is_conflict()
            {
                return Err(e.into());
            }
            let _ = self.objects.delete(&path).await;
            Ok(None)
        };
        match self.store_verified(&header, object).await {
            Ok(()) => {}
            Err(e) if e.is::<archive::IntegrityError>() => return refuse().await,
            Err(e) => return Err(e),
        }
        let result = match self.publish(pending, revision, header).await {
            Ok(v) => Some(v.header),
            Err(e) if matches!(e.downcast_ref::<Error>(), Some(Error::Missing)) => store
                .get(HEADER, hash)
                .await?
                .value
                .map(serde_json::from_value)
                .transpose()?,
            Err(e) if matches!(e.downcast_ref::<Error>(), Some(Error::StorageFull { .. })) => {
                return refuse().await;
            }
            Err(e) => return Err(e),
        };
        let _ = self.objects.delete(&path).await;
        Ok(result)
    }

    // A signed URL can be reused until expiry, including after cancellation
    // or a successful transfer. A durable marker covers any subsequent PUT.
    pub(crate) async fn cleanup_incoming(&self, now: i64) -> Result<()> {
        let store = self.reactor.store();
        let mut after = None;
        loop {
            let page = store.scan(CLEANUP, "", after.as_deref(), 512).await?;
            let done = page.len() < 512;
            for record in page {
                after = Some(record.key.clone());
                let expiry = parse_millis(record.value.as_str().ok_or(Error::Invalid)?)?;
                if now < expiry.saturating_add(60_000) {
                    continue;
                }
                let id = &record.key;
                if store.get(RESERVATION, id).await?.value.is_some() {
                    continue;
                }
                match self.objects.delete(&incoming(id)).await {
                    Ok(()) | Err(object_store::Error::NotFound { .. }) => {}
                    Err(_) => anyhow::bail!("could not clean S3 staging area"),
                }
                let mut batch = Commit::default();
                batch
                    .guard(CLEANUP, id, record.revision)
                    .delete(CLEANUP, id);
                if let Err(e) = store.commit(batch).await
                    && !e.is_conflict()
                {
                    return Err(e.into());
                }
            }
            if done {
                return Ok(());
            }
        }
    }
}
