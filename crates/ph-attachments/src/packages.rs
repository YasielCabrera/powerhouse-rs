//! Attachment service for a bound package request. No bearer credential or
//! store path crosses the extension boundary. Each read is authorized using
//! the caller's current scopes and an applied, typed document reference.
use super::*;
use anyhow::Context;
use base64::{Engine, engine::general_purpose::STANDARD};
use ph_api::{PackageService, RequestContext, Value, async_trait};
use ph_rt::{JoinHandle, time::timeout};
use ph_sdk::DocumentKey;
use std::{
    collections::{BTreeMap, BTreeSet},
    time::Duration,
};
use tokio::sync::{Mutex, mpsc};

const BLOCK: usize = 256 * 1024;
struct Sink {
    subject: Subject,
    sender: mpsc::Sender<Option<Bytes>>,
    result: JoinHandle<Result<Upload>>,
}
pub struct PackageAttachments {
    routes: Routes,
    streams: Streams,
}
impl PackageAttachments {
    pub fn new(routes: Routes) -> Self {
        Self {
            routes,
            streams: Default::default(),
        }
    }
    async fn read(&self, ctx: &RequestContext, method: &str, input: &Value) -> Result<Value> {
        let r = &self.routes;
        let hash = parse_ref(input["ref"].as_str().unwrap_or_default())?;
        let id = input["documentId"].as_str().ok_or(Error::Missing)?;
        let document = ctx
            .get(&DocumentKey::main(id))
            .await?
            .ok_or(Error::Missing)?;
        let record = r
            .service
            .read_reference(&document, &hash, method, input)
            .await?;
        if method != "target" {
            return Ok(record);
        }
        let id = &document.header.id;
        let ttl = match &input["expiresIn"] {
            Value::Null => None,
            wanted => Some(wanted.as_f64().unwrap_or_default()),
        };
        let ttl = u64::from(r.lifetime(ttl)?);
        #[cfg(feature = "s3")]
        if let Some(direct) = &r.service.direct {
            return direct.download(&r.service.place(&hash).await?, ttl).await;
        }
        let signer = r
            .signer
            .as_ref()
            .context("download signing is unavailable")?;
        let expires = r.service.reactor.store().now_ms().await? / 1000 + ttl;
        let mut url = r
            .public_url
            .as_ref()
            .context("configure a public URL to issue share links")?
            .join(&format!("attachments/{hash}"))?;
        url.query_pairs_mut()
            .append_pair("documentId", id)
            .append_pair("expires", &expires.to_string())
            .append_pair("signature", &signer.sign(&hash, id, expires)?);
        Ok(
            json!({"kind":"presigned-get","method":"GET","url":url.as_str(),"headers":{},"expiresAtUtc":millis_iso((expires*1000)as i64)?}),
        )
    }
    async fn answer(
        &self,
        ctx: &RequestContext,
        method: &str,
        input: Value,
        write: bool,
    ) -> Result<Value> {
        match method {
            "stat" | "download" | "target" => self.read(ctx, method, &input).await,
            "reserve" | "begin" | "chunk" | "finish" | "abort" if write => {
                match method {
                    "abort" => crate::http::require_account(ctx)?,
                    _ => crate::http::require_contributor(ctx)?,
                }
                self.streams
                    .write(&self.routes.service, &ctx.subject, method, input)
                    .await
            }
            _ => Err(Error::Forbidden.into()),
        }
    }
}
#[async_trait]
impl PackageService for PackageAttachments {
    async fn call(
        &self,
        ctx: &RequestContext,
        method: &str,
        input: Value,
        write: bool,
    ) -> Result<Value> {
        ctx.valid()?;
        let answer = self.answer(ctx, method, input, write).await;
        // Package code and its clients may read why, as in TypeScript.
        answer.map_err(|error| match error.downcast_ref::<Error>() {
            Some(reason) => {
                let reason = reason.to_string();
                error.context(reason)
            }
            None => error,
        })
    }
}

/// Bounded, per-host uploads shared by the native webview and package workers.
/// The host supplies an authenticated subject and controls allowed methods.
/// Dropping the session closes the writers without committing partial data.
#[derive(Default)]
pub struct Streams {
    active: Mutex<BTreeMap<String, Sink>>,
}
impl Streams {
    async fn begin(&self, service: &Service, subject: &Subject, id: &str) -> Result<()> {
        let service = service.clone();
        service.reservation(subject, id).await?;
        let mut active = self.active.lock().await;
        active.retain(|_, s| !s.result.is_finished());
        ensure!(
            !active.contains_key(id) && active.len() < 32,
            "attachment transfer busy"
        );
        let (sender, rx) = mpsc::channel::<Option<Bytes>>(2);
        let owner = subject.clone();
        let reservation = id.to_string();
        let result = ph_rt::spawn(async move {
            // Only an explicit finish can commit bytes. Losing the worker,
            // cancelling or stalling never turns a prefix into a valid file.
            let stream = futures::stream::unfold(rx, |mut rx| async move {
                match timeout(Duration::from_secs(30), rx.recv()).await {
                    Ok(Some(Some(block))) => Some((Ok(block), rx)),
                    Ok(Some(None)) => None,
                    _ => Some((Err(anyhow::anyhow!("attachment transfer interrupted")), rx)),
                }
            });
            service.upload(&owner, &reservation, stream).await
        });
        active.insert(
            id.into(),
            Sink {
                subject: subject.clone(),
                sender,
                result,
            },
        );
        Ok(())
    }
    pub async fn write(
        &self,
        service: &Service,
        subject: &Subject,
        method: &str,
        input: Value,
    ) -> Result<Value> {
        if matches!(method, "reserve" | "reservePrivate") {
            let mut options: Options = serde_json::from_value(input)?;
            if let Some(hash) = &mut options.client_hash {
                hash.make_ascii_lowercase();
            }
            return match service
                .reserve_inner(subject, options, method == "reserve", false, None)
                .await
            {
                Ok(value) => Ok(json!(value)),
                Err(err) => match err.downcast_ref::<Error>() {
                    Some(Error::AlreadyExists(reference)) => {
                        Ok(json!({"exists":reference,"hash":parse_ref(reference)?}))
                    }
                    _ => Err(err),
                },
            };
        }
        let id = input["id"].as_str().context("missing reservation id")?;
        if method == "begin" {
            self.begin(service, subject, id).await?;
            return Ok(Value::Null);
        }
        let mut active = self.active.lock().await;
        let sink = active.get(id).ok_or(Error::Missing)?;
        ensure!(sink.subject == *subject, Error::Forbidden);
        if method == "chunk" {
            let data = input["data"].as_str();
            let data = data.ok_or(Error::Invalid("data must be the bytes in Base64"))?;
            let data = STANDARD.decode(data)?;
            ensure!(data.len() <= BLOCK, Error::TooLarge);
            let sender = sink.sender.clone();
            drop(active);
            sender
                .send(Some(data.into()))
                .await
                .context("upload interrupted")?;
            return Ok(Value::Null);
        }
        ensure!(
            matches!(method, "finish" | "abort"),
            "unknown attachment method"
        );
        let sink = active.remove(id).ok_or(Error::Missing)?;
        drop(active);
        if method == "abort" {
            drop(sink.sender);
            let _ = sink.result.await?;
            return Ok(Value::Null);
        }
        let _ = sink.sender.send(None).await;
        Ok(json!(sink.result.await??))
    }
}

/// The scopes whose operations give this caller a file. As in TypeScript, there
/// are none for a caller who cannot read the global scope.
pub(crate) fn scopes_of(document: &ph_sdk::Document) -> Result<BTreeSet<String>> {
    let state = document.state.as_object().context("missing scopes")?;
    ensure!(state.contains_key(ph_sdk::GLOBAL), Error::Missing);
    Ok(state.keys().cloned().collect())
}

impl Service {
    /// Resolve a typed reference of a stored operation using only scopes in a host-supplied
    /// authorized document. The host refreshes that document for every request.
    pub async fn read_reference(
        &self,
        document: &ph_sdk::Document,
        hash: &str,
        method: &str,
        input: &Value,
    ) -> Result<Value> {
        validate_hash(hash)?;
        let scopes = scopes_of(document)?;
        ensure!(document.header.branch == ph_wire::MAIN, Error::Missing);
        let id = &document.header.id;
        let is_named = self.files.is_named(id, hash, Some(&scopes), false);
        ensure!(is_named.await?, Error::Missing);
        let header = self.stat(hash).await?;
        if method == "stat" {
            return Ok(json!(header));
        }
        ensure!(header.status == Status::Available, Error::Missing);
        if method == "download" {
            let outside = || Error::Invalid("offset must be a position in the file");
            let offset = input["offset"].as_u64().ok_or_else(outside)?;
            ensure!(offset < header.size_bytes, outside());
            let end = offset.saturating_add(BLOCK as u64).min(header.size_bytes);
            let name = self.place(hash).await?;
            let chunk = self.blobs.open(&name, Some(offset..end)).await?;
            let chunk = chunk.ok_or(Error::Missing)?.bytes().await?;
            ensure!(
                chunk.len() as u64 == end - offset,
                "unexpected attachment length"
            );
            return Ok(json!(STANDARD.encode(chunk)));
        }
        ensure!(method == "target", "unknown attachment method");
        Ok(Value::Null)
    }
}
