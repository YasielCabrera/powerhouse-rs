use crate::{Error, validate_hash};
use anyhow::{Result, ensure};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use hmac::{Hmac, Mac};
use sha2::Sha256;

#[derive(Clone)]
pub struct DownloadSigner(Hmac<Sha256>);
impl DownloadSigner {
    pub fn new(secret: impl AsRef<[u8]>) -> Result<Self> {
        let secret = secret.as_ref();
        ensure!(secret.len() >= 32, "attachment signing secret is too short");
        Ok(Self(Hmac::new_from_slice(secret).map_err(|_| {
            Error::Invalid("Invalid attachment signing secret")
        })?))
    }
    pub fn ephemeral() -> Self {
        let mut secret = [0; 32];
        for chunk in secret.chunks_mut(16) {
            chunk.copy_from_slice(uuid::Uuid::new_v4().as_bytes());
        }
        Self::new(secret).expect("random secret length")
    }
    fn mac(&self, hash: &str, id: &str, expires: &str) -> Result<Hmac<Sha256>> {
        validate_hash(hash)?;
        ensure!(
            !id.is_empty()
                && !expires.is_empty()
                && expires.len() <= 16
                && !expires.starts_with('0')
                && expires.bytes().all(|b| b.is_ascii_digit()),
            Error::Invalid("Invalid parameters of a signed download")
        );
        let mut mac = self.0.clone();
        mac.update(&serde_json::to_vec(&[
            "attachment-download/v1",
            hash,
            id,
            expires,
        ])?);
        Ok(mac)
    }
    pub fn sign(&self, hash: &str, document_id: &str, expires: u64) -> Result<String> {
        Ok(URL_SAFE_NO_PAD.encode(
            self.mac(hash, document_id, &expires.to_string())?
                .finalize()
                .into_bytes(),
        ))
    }
    pub fn verify(
        &self,
        hash: &str,
        id: &str,
        expires: &str,
        signature: &str,
        now_ms: u64,
    ) -> bool {
        if signature.len() != 43 || expires.parse::<u64>().map_or(true, |t| t <= now_ms / 1000) {
            return false;
        }
        let Ok(mac) = self.mac(hash, id, expires) else {
            return false;
        };
        let Ok(bytes) = URL_SAFE_NO_PAD.decode(signature) else {
            return false;
        };
        mac.verify_slice(&bytes).is_ok()
    }
}
