//! Reservations belong to one port and one worker session. Bytes are kept in
//! PGlite outside the JSON journal so opening the Reactor never loads files.
use super::*;
use ph_attachment_core::{
    Files, Header, Options, Reservation, Status, Upload, hash, parse_ref, reference,
};
use ph_wire::{millis_iso, parse_millis};

/// The host can choose another limit.
pub const MAX_BYTES: u64 = 32 * 1024 * 1024;
const MAX_PENDING: usize = 128;
const RESERVATION_MS: i64 = 15 * 60 * 1000;

#[derive(Default)]
pub(crate) struct Reservations(Mutex<BTreeMap<String, (String, Reservation)>>);
impl Reservations {
    pub fn forget(&self, session: &str) {
        if let Ok(mut all) = self.0.lock() {
            all.retain(|_, (s, _)| s != session);
        }
    }
}
impl Service {
    /// Dedicated binary RPC. `args` contains only metadata, never file bytes.
    pub async fn attachment(
        &self,
        session: &str,
        method: &str,
        args: &Value,
        data: &[u8],
    ) -> Result<Value> {
        let reactor = self.client.reactor();
        reactor.check_author()?;
        let now = i64::try_from(reactor.store().now_ms().await?)?;
        let time = millis_iso(now)?;
        ensure!(
            data.len() as u64 <= self.max_attachment_bytes,
            "UploadTooLarge"
        );
        let mut requested = None;
        match method {
            "receive" if session == "network" => {
                let mut header: Header = serde_json::from_value(args["header"].clone())?;
                ensure!(
                    header.hash == args["hash"]
                        && header.hash == hash(data)
                        && header.size_bytes == data.len() as u64
                        && header.status == Status::Available,
                    "AttachmentIntegrityError"
                );
                let mut options = Options::new(&header.file_name, &header.mime_type)
                    .hash_first(&header.hash, header.size_bytes);
                options.extension = header.extension.take();
                let mut options = options.mended();
                options.validate()?;
                header.file_name = options.file_name;
                header.mime_type = options.mime_type;
                header.extension = options.extension;
                parse_millis(&header.created_at_utc)?;
                header.last_accessed_at_utc = time;
                header.expires_at_utc = None;
                header.source = "sync".into();
                return Ok(json!(header));
            }
            "grant" if session == "network" => {
                let channel = self
                    .sync
                    .load(ph_sync::Role::Request, text(&args["channel"])?)
                    .await?;
                ensure!(
                    self.reaches(&channel, args["url"].as_str())?,
                    "AttachmentNotFound"
                );
                ph_attachment_sync::grant(
                    reactor,
                    &channel,
                    text(&args["documentId"])?,
                    text(&args["hash"])?,
                    args["upload"] == true,
                )
                .await
                .map_err(|_| anyhow::anyhow!("AttachmentNotFound"))?;
                return Ok(Value::Null);
            }
            "read" => {
                let digest = parse_ref(text(&args["ref"])?)?;
                let key = DocumentKey::main(text(&args["documentId"])?);
                let doc = self
                    .client
                    .read()
                    .require(&key)
                    .await
                    .map_err(|_| anyhow::anyhow!("AttachmentNotFound"))?;
                let scopes = doc
                    .state
                    .as_object()
                    .context("missing document state")?
                    .keys()
                    .cloned()
                    .collect();
                let files = Files::new(reactor.clone());
                let is_named = files.is_named(&doc.header.id, &digest, Some(&scopes), false);
                ensure!(is_named.await?, "AttachmentNotFound");
                requested = Some(digest);
            }
            "reserve" => {
                let mut opts: Options = serde_json::from_value(args.clone())?;
                opts.validate()?;
                ensure!(
                    opts.size_bytes
                        .is_none_or(|v| v <= self.max_attachment_bytes),
                    "UploadTooLarge"
                );
                if let Some(id) = &opts.document_id {
                    self.client.read().require(&DocumentKey::main(id)).await?;
                }
                let reservation = Reservation {
                    reservation_id: Uuid::new_v4().to_string(),
                    reference: opts.client_hash.as_deref().map(reference).transpose()?,
                    created_at_utc: time,
                    expires_at_utc: millis_iso(now + RESERVATION_MS)?,
                    options: opts,
                };
                let mut pending = self
                    .files
                    .0
                    .lock()
                    .map_err(|_| anyhow::anyhow!("StorageClosed"))?;
                pending
                    .retain(|_, (_, r)| parse_millis(&r.expires_at_utc).is_ok_and(|end| end > now));
                ensure!(pending.len() < MAX_PENDING, "TooManyPendingAttachments");
                pending.insert(
                    reservation.reservation_id.clone(),
                    (session.into(), reservation.clone()),
                );
                return Ok(json!(reservation));
            }
            "verify" => {
                ensure!(hash(data) == args["hash"], "AttachmentIntegrityError");
                return Ok(Value::Null);
            }
            "send" | "finish" | "renew" => {}
            _ => anyhow::bail!("UnknownAttachmentMethod"),
        }
        let (digest, upload) = {
            let mut pending = self
                .files
                .0
                .lock()
                .map_err(|_| anyhow::anyhow!("StorageClosed"))?;
            pending.retain(|_, (_, r)| parse_millis(&r.expires_at_utc).is_ok_and(|end| end > now));
            if let Some(digest) = requested {
                let active = pending
                    .values()
                    .map(|(_, r)| r)
                    .find(|r| r.options.client_hash.as_ref() == Some(&digest));
                return Ok(json!({"hash":digest,"reservation":active}));
            }
            let id = text(&args["reservationId"])?;
            let (_, r) = pending
                .get_mut(id)
                .filter(|(s, _)| s == session)
                .context("ReservationNotFound")?;
            if method == "finish" {
                pending.remove(id);
                return Ok(Value::Null);
            }
            if method == "renew" {
                r.expires_at_utc = millis_iso(now + RESERVATION_MS)?;
                return Ok(Value::Null);
            }
            let opts = &r.options;
            let size = data.len() as u64;
            if let Some(declared) = opts.size_bytes
                && declared != size
            {
                return Ok(json!({"error":"SizeMismatch","declared":declared,"actual":size}));
            }
            let digest = hash(data);
            if let Some(claimed) = &opts.client_hash
                && digest != *claimed
            {
                return Ok(json!({"error":"HashMismatch","claimed":claimed,"actual":digest}));
            }
            let header = Header {
                hash: digest.clone(),
                file_name: opts.file_name.clone(),
                mime_type: opts.mime_type.clone(),
                size_bytes: size,
                extension: opts.extension.clone(),
                source: "local".into(),
                status: Status::Available,
                created_at_utc: r.created_at_utc.clone(),
                last_accessed_at_utc: time,
                expires_at_utc: None,
            };
            let upload = json!(Upload {
                hash: digest.clone(),
                reference: reference(&digest)?,
                header
            });
            (digest, upload)
        };
        // The document that named it before is erased, and its successor comes.
        self.forget_erased(&[digest]).await?;
        Ok(upload)
    }
}
