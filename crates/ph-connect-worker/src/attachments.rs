//! Reservations belong to one port and one worker session. Bytes are kept in
//! PGlite outside the JSON journal so opening the Reactor never loads files.
use super::*;
use crate::erasures::Promised;
use ph_attachment_core::{
    Files, Header, Options, Reservation, Status, Upload, hash, parse_ref, reference,
};
use ph_wire::{millis_iso, parse_millis};

/// The host can choose another limit.
pub const MAX_BYTES: u64 = 32 * 1024 * 1024;
const MAX_PENDING: usize = 128;
const RESERVATION_MS: i64 = 15 * 60 * 1000;

struct Pending {
    session: String,
    reservation: Reservation,
    /// The end of the log before anybody could name the file.
    head: u64,
}
impl Pending {
    fn is_open(&self, now: i64) -> bool {
        parse_millis(&self.reservation.expires_at_utc).is_ok_and(|end| end > now)
    }
}
#[derive(Default)]
pub(crate) struct Reservations {
    pending: Mutex<BTreeMap<String, Pending>>,
    pub promised: Arc<Promised>,
}
impl Reservations {
    pub fn forget(&self, session: &str) {
        if let Ok(mut all) = self.pending.lock() {
            all.retain(|_, pending| pending.session != session);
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
                let head = reactor.store().head().await?;
                let mut pending = self
                    .files
                    .pending
                    .lock()
                    .map_err(|_| anyhow::anyhow!("StorageClosed"))?;
                pending.retain(|_, pending| pending.is_open(now));
                ensure!(pending.len() < MAX_PENDING, "TooManyPendingAttachments");
                if let Some(hash) = &reservation.options.client_hash {
                    self.files.promised.add(hash, head, now);
                }
                let one = Pending {
                    session: session.into(),
                    reservation: reservation.clone(),
                    head,
                };
                pending.insert(reservation.reservation_id.clone(), one);
                return Ok(json!(reservation));
            }
            "verify" => {
                ensure!(hash(data) == args["hash"], "AttachmentIntegrityError");
                return Ok(Value::Null);
            }
            "send" | "finish" | "renew" => {}
            _ => anyhow::bail!("UnknownAttachmentMethod"),
        }
        let (digest, answer) = {
            let mut pending = self
                .files
                .pending
                .lock()
                .map_err(|_| anyhow::anyhow!("StorageClosed"))?;
            pending.retain(|_, pending| pending.is_open(now));
            if let Some(digest) = requested {
                let active = pending
                    .values()
                    .map(|pending| &pending.reservation)
                    .find(|r| r.options.client_hash.as_ref() == Some(&digest));
                return Ok(json!({"hash":digest,"reservation":active}));
            }
            let id = text(&args["reservationId"])?;
            let Pending {
                reservation: r,
                head,
                ..
            } = pending
                .get_mut(id)
                .filter(|pending| pending.session == session)
                .context("ReservationNotFound")?;
            let head = *head;
            if method == "renew" {
                r.expires_at_utc = millis_iso(now + RESERVATION_MS)?;
                return Ok(Value::Null);
            }
            if method == "finish" {
                // Without the bytes, because this worker has them already.
                let digest = r.options.client_hash.clone();
                pending.remove(id);
                (digest, Value::Null)
            } else {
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
                self.files.promised.add(&digest, head, now);
                let upload = Upload {
                    hash: digest.clone(),
                    reference: reference(&digest)?,
                    header,
                };
                (Some(digest), json!(upload))
            }
        };
        // The document that named it before is erased, and its successor comes.
        self.forget_erased(digest.as_slice()).await?;
        Ok(answer)
    }
}
