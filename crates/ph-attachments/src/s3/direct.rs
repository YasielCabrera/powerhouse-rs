//! Only reservation-scoped staging keys receive untrusted writes. A successful
//! PUT has no Switchboard callback, so reads, retries and the background sweep
//! settle reservations by validating the bytes before publishing metadata.
use super::{ACCESS, S3Config, SECRET, required};
use crate::duty::{Page, earlier};
use crate::{
    Error, HEADER, Header, Pending, RESERVATION, Reservation, Service, Status, archive,
    objects::{Names, Objects},
};
use anyhow::{Context, Result, ensure};
use base64::{Engine, engine::general_purpose::STANDARD};
use hmac::{Hmac, Mac};
use object_store::{
    aws::{AmazonS3, AmazonS3Builder},
    path::Path,
    prefix::PrefixStore,
    signer::Signer,
};
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, utf8_percent_encode};
use ph_http::{Method, header};
use ph_store::Commit;
use ph_wire::{millis_iso, parse_millis, timestamp};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, sync::Arc, time::Duration};
use url::{Position, Url};

const CHECKSUM: &str = "x-amz-checksum-sha256";
const UNRESERVED: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'_')
    .remove(b'.')
    .remove(b'~');
pub(crate) const CLEANUP: &str = "attachments.incoming";
#[derive(Clone)]
pub(crate) struct Direct {
    store: AmazonS3,
    prefix: String,
}
/// Sign an address that has the other parameters of AWS Signature Version 4
/// again, with these headers next to its host.
fn sign(
    method: &Method,
    mut url: Url,
    headers: &BTreeMap<&str, String>,
    secret: &str,
) -> Result<Url> {
    let host = url[Position::BeforeHost..Position::AfterPort].to_owned();
    let mut headers = headers.clone();
    headers.insert("host", host);
    let names = headers.keys().copied().collect::<Vec<_>>().join(";");
    let mut query: BTreeMap<String, String> = url.query_pairs().into_owned().collect();
    query.remove("X-Amz-Signature");
    query.insert("X-Amz-SignedHeaders".into(), names.clone());
    let part = |name: &str| query.get(name).context("incomplete S3 address");
    let date = part("X-Amz-Date")?;
    let scope = part("X-Amz-Credential")?;
    let (_, scope) = scope.split_once('/').context("invalid S3 credential")?;

    let encoded = |text: &str| utf8_percent_encode(text, UNRESERVED).to_string();
    let parameters: Vec<_> = query
        .iter()
        .map(|(name, value)| format!("{}={}", encoded(name), encoded(value)))
        .collect();
    let parameters = parameters.join("&");
    let lines: String = headers
        .iter()
        .map(|(name, value)| {
            let words: Vec<_> = value.split_whitespace().collect();
            format!("{name}:{}\n", words.join(" "))
        })
        .collect();
    let request = format!(
        "{method}\n{}\n{parameters}\n{lines}\n{names}\nUNSIGNED-PAYLOAD",
        url.path()
    );
    let request = hex::encode(Sha256::digest(request));
    let text = format!("AWS4-HMAC-SHA256\n{date}\n{scope}\n{request}");
    let mac = |key: &[u8], text: &str| -> Result<Vec<u8>> {
        let mut mac = Hmac::<Sha256>::new_from_slice(key)?;
        mac.update(text.as_bytes());
        Ok(mac.finalize().into_bytes().to_vec())
    };
    let mut key = format!("AWS4{secret}").into_bytes();
    // The day, the region, the service and the end of the scope.
    for part in scope.split('/') {
        key = mac(&key, part)?;
    }
    let signature = hex::encode(mac(&key, &text)?);
    url.set_query(Some(&format!("{parameters}&X-Amz-Signature={signature}")));
    Ok(url)
}
/// The reason can name the address and the credentials.
fn unsigned(step: &'static str) -> Error {
    tracing::warn!("could not sign an address of S3 for the {step} of an attachment");
    Error::NoTarget(step)
}
fn incoming(id: &str) -> String {
    format!("incoming/{id}")
}

impl Direct {
    fn key(&self, path: &str) -> Path {
        Path::from(format!("{}/{}", self.prefix, path))
    }
    pub(crate) async fn upload(&self, r: &Reservation, ttl: u32) -> Result<Value> {
        let hash = r
            .options
            .client_hash
            .as_deref()
            .context("missing S3 checksum")?;
        let checksum = STANDARD.encode(hex::decode(hash)?);
        let size = r.options.size_bytes.context("missing S3 upload size")?;
        let mime = &r.options.mime_type;
        // Without the length, the address would take any file with this digest.
        let headers = BTreeMap::from([
            (header::CONTENT_LENGTH.as_str(), size.to_string()),
            (header::CONTENT_TYPE.as_str(), mime.clone()),
            (CHECKSUM, checksum.clone()),
        ]);
        let url = self
            .signed_put(&self.key(&incoming(&r.reservation_id)), ttl, &headers)
            .await
            .map_err(|_| unsigned("upload"))?;
        // Every HTTP client sends the length itself, and a page may not set it.
        Ok(
            json!({"kind":"presigned-put","method":"PUT","headers":{"content-type":mime,CHECKSUM:checksum},"url":url.as_str(),"expiresAtUtc":r.expires_at_utc}),
        )
    }
    /// The object store knows the address and the credentials, but it refuses
    /// to sign a length.
    async fn signed_put(
        &self,
        key: &Path,
        ttl: u32,
        headers: &BTreeMap<&str, String>,
    ) -> Result<Url> {
        let ttl = Duration::from_secs(ttl.into());
        let url = self.store.signed_url(Method::PUT, key, ttl).await?;
        let credential = self.store.credentials().get_credential().await?;
        sign(&Method::PUT, url, headers, &credential.secret_key)
    }
    pub(crate) async fn download(&self, path: &str, ttl: u64) -> Result<Value> {
        let expires = millis_iso(parse_millis(&timestamp())? + i64::try_from(ttl)? * 1000)?;
        let url = self
            .store
            .signed_url(Method::GET, &self.key(path), Duration::from_secs(ttl))
            .await
            .map_err(|_| unsigned("download"))?;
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
        ph_http::use_ring();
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
        let objects = PrefixStore::new(store.clone(), prefix.as_str());
        let mut objects = Objects::new(Arc::new(objects));
        objects.names = Names::Nested;
        objects.bucket = true;
        let mut s = Self::over(reactor, Arc::new(objects));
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
        let hash = kind.client_hash.as_deref().context("missing S3 checksum")?;
        let size = kind.size_bytes.context("missing S3 upload size")?;
        ensure!(size <= self.max_bytes, Error::TooLarge);
        let id = &r.reservation_id;
        let path = incoming(id);
        let Some(object) = self.blobs.open(&path, None).await? else {
            return Ok(None);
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
            let _ = self.blobs.delete(&path).await;
            Ok(None)
        };
        let name = match self.store_verified(&header, object).await {
            Ok(name) => name,
            Err(e) if e.is::<archive::IntegrityError>() => return refuse().await,
            Err(e) => return Err(e),
        };
        let result = match self.publish(pending, revision, header, &name).await {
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
        let _ = self.blobs.delete(&path).await;
        Ok(result)
    }

    // A signed URL can be reused until expiry, including after cancellation
    // or a successful transfer. A durable marker covers any subsequent PUT.
    pub(crate) async fn cleanup_incoming(
        &self,
        now: i64,
        after: Option<String>,
        rows: u32,
    ) -> Result<Page> {
        let store = self.reactor.store();
        let page = store.scan(CLEANUP, "", after.as_deref(), rows).await?;
        let mut result = Page::of(&page, rows);
        for record in page {
            let expiry = parse_millis(record.value.as_str().context("invalid S3 cleanup")?)?;
            let due = expiry.saturating_add(60_000);
            if now < due {
                result.soonest = earlier(result.soonest, Some(due));
                continue;
            }
            let id = &record.key;
            if store.get(RESERVATION, id).await?.value.is_some() {
                result.soonest = Some(now);
                continue;
            }
            let cleaned = self.blobs.delete(&incoming(id)).await;
            cleaned.context("could not clean S3 staging area")?;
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
        Ok(result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Options;
    use object_store::{CredentialProvider, aws::AwsCredential, signer::SignedUrlOptions};

    fn direct(endpoint: &str) -> Result<Direct> {
        let store = AmazonS3Builder::new()
            .with_region("us-east-1")
            .with_bucket_name("files")
            .with_access_key_id("local")
            .with_secret_access_key("test/secret+key")
            .with_endpoint(endpoint)
            .with_allow_http(true)
            .build()?;
        Ok(Direct {
            store,
            prefix: "tenant/a_b.c~d".into(),
        })
    }
    fn parameter(url: &Url, name: &str) -> Option<String> {
        let mut pairs = url.query_pairs();
        pairs.find(|(key, _)| key == name).map(|(_, v)| v.into())
    }

    /// The signature over the length keeps a client from storing more bytes
    /// than it announced.
    #[tokio::test]
    async fn an_upload_address_is_only_good_for_the_announced_size() -> Result<()> {
        let direct = direct("https://s3.example.org")?;
        let reservation = Reservation {
            reservation_id: "one".into(),
            options: Options::new("a.txt", "text/plain").hash_first(&crate::hash(b"abc"), 3),
            created_at_utc: timestamp(),
            expires_at_utc: timestamp(),
            reference: None,
        };
        let target = direct.upload(&reservation, 60).await?;
        let url = Url::parse(target["url"].as_str().context("url")?)?;
        assert_eq!(
            parameter(&url, "X-Amz-SignedHeaders").as_deref(),
            Some("content-length;content-type;host;x-amz-checksum-sha256")
        );
        assert_eq!(parameter(&url, "X-Amz-Expires").as_deref(), Some("60"));
        assert!(target["headers"].get("content-length").is_none());
        Ok(())
    }

    /// A peer that cannot use the bucket sends the file to the server.
    #[tokio::test]
    async fn a_server_with_a_bucket_also_takes_the_file_itself() -> Result<()> {
        let reactor = ph_sdk::Reactor::memory(ph_sdk::Registry::new())?;
        let host = ph_api::Host::open(reactor.clone());
        let mut service = Service::memory(reactor);
        // Nobody can send anything to this address.
        service.direct = Some(direct("https://127.0.0.1:1")?);
        let key = ph_identity::AppKey::generate();
        let claims = ph_identity::Claims {
            address: "0x0000000000000000000000000000000000000001".into(),
            app_key: key.did().into(),
            chain_id: 1,
            network_id: "eip155".into(),
            expires_at: None,
        };
        host.credentials.grant(&claims, None)?;
        let now = parse_millis(&timestamp())? / 1000;
        let token = key.bearer(&claims.address, "eip155", 1, now, 60, None)?;
        let routes = crate::router(crate::Routes::new(host, service.clone()));
        let server = ph_api::serve_router(routes, "127.0.0.1:0".parse()?).await?;
        let remote = crate::Remote::new(&format!("http://{}", server.address))?
            .authorization(move || Ok(token.clone()));

        let own = Service::memory(ph_sdk::Reactor::memory(ph_sdk::Registry::new())?);
        let user = ph_sdk::Subject::default();
        let hash = crate::hash(b"abc");
        let options = Options::new("a.txt", "text/plain").hash_first(&hash, 3);
        let id = own.reserve(&user, options).await?.reservation_id;
        own.put(&user, &id, bytes::Bytes::from_static(b"abc"))
            .await?;
        assert_eq!(remote.push(&own, &hash).await?, crate::reference(&hash)?);
        assert_eq!(service.stat(&hash).await?.status, Status::Available);
        Ok(())
    }

    #[derive(Debug)]
    struct NoCredentials;
    #[async_trait::async_trait]
    impl CredentialProvider for NoCredentials {
        type Credential = AwsCredential;
        async fn get_credential(&self) -> object_store::Result<Arc<AwsCredential>> {
            Err(object_store::Error::Generic {
                store: "S3",
                source: "secret-reason at https://s3.example.org".into(),
            })
        }
    }

    #[tokio::test]
    async fn a_failure_of_the_bucket_has_a_status_without_its_reason() -> Result<()> {
        let mut models = ph_sdk::Registry::new();
        models.register(ph_examples::files::model()?)?;
        let reactor = ph_sdk::Reactor::memory(models)?;
        let host = ph_api::Host::open(reactor.clone());
        let mut service = Service::memory(reactor.clone());
        let nobody = ph_sdk::Subject::default();
        let options = Options::new("a.txt", "text/plain");
        let id = service.reserve(&nobody, options).await?.reservation_id;
        let bytes = bytes::Bytes::from_static(b"abc");
        let hash = service.put(&nobody, &id, bytes).await?.hash;
        let client = ph_sdk::Client::new(reactor);
        let document = client.create_named(ph_examples::files::ID, "Notes").await?;
        let input = json!({"name":"Note","attachment":crate::reference(&hash)?});
        let add = ph_sdk::Action::new("ADD_FILE", input);
        client.apply(&document.key(), add).await?;

        let store = AmazonS3Builder::new()
            .with_region("us-east-1")
            .with_bucket_name("files")
            .with_endpoint("https://s3.example.org")
            .with_credentials(Arc::new(NoCredentials))
            .build()?;
        service.direct = Some(Direct {
            store: store.clone(),
            prefix: "tenant".into(),
        });
        let mut objects = Objects::new(Arc::new(store));
        objects.bucket = true;
        service.blobs = Arc::new(objects);
        let failed = service.blobs.delete("one").await.unwrap_err();
        assert_eq!(format!("{failed:#}"), "Attachment storage unavailable");
        let routes = crate::router(crate::Routes::new(host, service));
        let server = ph_api::serve_router(routes, "127.0.0.1:0".parse()?).await?;
        let url = format!("http://{}/attachments", server.address);
        let document = format!("documentId={}", document.header.id);
        let client = reqwest::Client::new();
        let upload = json!({"fileName":"b.txt","mimeType":"text/plain","clientHash":crate::hash(b"b"),"sizeBytes":1});
        for (request, reason) in [
            (
                client.get(format!("{url}/{hash}/download-target?{document}")),
                "Attachment download target unavailable",
            ),
            (
                client.get(format!("{url}/{hash}?{document}")),
                "Attachment storage unavailable",
            ),
            (
                client.post(format!("{url}/reservations")).json(&upload),
                "Attachment upload target unavailable",
            ),
        ] {
            let answer = request.send().await?;
            assert_eq!(answer.status(), 502);
            assert_eq!(answer.json::<Value>().await?, json!({"error":reason}));
        }
        Ok(())
    }

    /// For the headers that both can sign, the result is that of the library.
    #[tokio::test]
    async fn signatures_agree_with_the_object_store() -> Result<()> {
        for endpoint in ["https://s3.example.org", "http://127.0.0.1:9000/base"] {
            let direct = direct(endpoint)?;
            let headers = BTreeMap::from([
                ("content-type", " text/plain;  charset=utf-8".to_owned()),
                (
                    CHECKSUM,
                    "ungWv48Bz+pBQUDeXa4iI7ADYaOWF3qctBD/YfIAFa0=".to_owned(),
                ),
            ]);
            let options =
                headers
                    .iter()
                    .try_fold(SignedUrlOptions::new(), |options, (name, value)| {
                        let name = header::HeaderName::try_from(*name)?;
                        anyhow::Ok(options.with_signed_header(name, value.parse()?))
                    })?;
            let key = direct.key(&incoming("one"));
            let ttl = Duration::from_secs(60);
            let expected = direct
                .store
                .signed_url_opts(Method::PUT, &key, ttl, &options)
                .await?;
            let signed = sign(&Method::PUT, expected.clone(), &headers, "test/secret+key")?;
            assert_eq!(signed.path(), expected.path());
            for name in ["X-Amz-SignedHeaders", "X-Amz-Date", "X-Amz-Signature"] {
                assert_eq!(parameter(&signed, name), parameter(&expected, name));
            }
        }
        Ok(())
    }
}
