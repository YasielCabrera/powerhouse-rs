use aes_gcm::{
    AeadCore, Aes256Gcm, KeyInit, Nonce, Tag,
    aead::{AeadInPlace, OsRng, rand_core::RngCore},
};
use anyhow::{Context, Result, ensure};
use base64::{Engine, engine::general_purpose::STANDARD};
use hmac::{Hmac, Mac};
use ph_identity::LockedFile;
use sha2::Sha256;
use std::path::Path;
use zeroize::Zeroizing;

pub const MASTER_ENV: &str = "PH_WORKFLOWS_SECRETS_MASTER_KEY";
pub(crate) const FILE: &str = "secrets.key";
const LABEL: &[u8] = b"reactor-workflow/secrets/key-check/v1";

/// No Debug, Display or Serialize. A value is materialized only while needed.
pub struct Value(Zeroizing<String>);
impl Value {
    pub fn new(text: String) -> Self {
        Self(Zeroizing::new(text))
    }
    pub fn expose(&self) -> &str {
        &self.0
    }
    pub(crate) fn decode(bytes: Zeroizing<Vec<u8>>) -> Result<Self> {
        let text = std::str::from_utf8(&bytes).context("invalid secret encoding")?;
        Ok(Self::new(text.to_owned()))
    }
}

pub struct MasterKey(Zeroizing<[u8; 32]>);
impl MasterKey {
    pub fn generate() -> Self {
        let mut key = Self(Zeroizing::new([0; 32]));
        OsRng.fill_bytes(&mut *key.0);
        key
    }
    pub fn from_hex(hex: &str) -> Result<Self> {
        let mut key = Self(Zeroizing::new([0; 32]));
        hex::decode_to_slice(hex, &mut *key.0)
            .context("workflow master key must be 64 hex characters")?;
        Ok(key)
    }
    pub fn file(path: impl AsRef<Path>) -> Result<Self> {
        let file = LockedFile::acquire(path.as_ref())?;
        if let Some(key) = Self::read(&file)? {
            return Ok(key);
        }
        let key = Self::generate();
        key.write(&file)?;
        Ok(key)
    }
    pub(crate) fn read(file: &LockedFile) -> Result<Option<Self>> {
        let Some(bytes) = file.read(128)? else {
            return Ok(None);
        };
        Self::from_hex(std::str::from_utf8(&bytes)?.trim()).map(Some)
    }
    pub(crate) fn write(&self, file: &LockedFile) -> Result<()> {
        let mut text = Zeroizing::new(hex::encode(&self.0[..]));
        text.push('\n');
        Ok(file.write(text.as_bytes())?)
    }
    /// A database shared between hosts requires an explicit key. A local
    /// profile uses the same owner-only hex key file as the TS host.
    pub fn load(local: Option<&Path>, memory: bool) -> Result<Self> {
        match std::env::var(MASTER_ENV) {
            Ok(text) => Self::from_hex(&Zeroizing::new(text)),
            Err(std::env::VarError::NotPresent) if memory => Ok(Self::generate()),
            Err(std::env::VarError::NotPresent) if local.is_some() => {
                Self::file(local.unwrap().join(FILE))
            }
            _ => anyhow::bail!("set {MASTER_ENV} for durable workflow secrets on this host"),
        }
    }
    fn check_mac(&self) -> Hmac<Sha256> {
        let mut mac = <Hmac<Sha256> as Mac>::new_from_slice(&self.0[..]).expect("fixed key length");
        mac.update(LABEL);
        mac
    }
    pub fn check(&self) -> String {
        hex::encode(self.check_mac().finalize().into_bytes())
    }
    pub fn verify(&self, check: &str) -> Result<()> {
        let tag = hex::decode(check).context("invalid workflow master key check")?;
        self.check_mac()
            .verify_slice(&tag)
            .map_err(|_| anyhow::anyhow!("workflow master key does not match this store"))
    }
    pub(crate) fn seal(&self, value: &str, context: &[u8]) -> Result<String> {
        let nonce = Aes256Gcm::generate_nonce(&mut OsRng);
        let mut raw = Zeroizing::new(vec![0u8; 28]);
        raw[..12].copy_from_slice(&nonce);
        raw.extend_from_slice(value.as_bytes());
        let cipher = Aes256Gcm::new((&*self.0).into());
        let tag = cipher
            .encrypt_in_place_detached(&nonce, context, &mut raw[28..])
            .map_err(|_| anyhow::anyhow!("cannot seal workflow secret"))?;
        raw[12..28].copy_from_slice(&tag);
        Ok(STANDARD.encode(&raw[..]))
    }
    pub(crate) fn open(&self, encoded: &str, context: &[u8]) -> Result<Value> {
        let raw = STANDARD
            .decode(encoded)
            .context("invalid encrypted value")?;
        ensure!(raw.len() >= 28, "truncated encrypted value");
        let nonce = Nonce::from(<[u8; 12]>::try_from(&raw[..12])?);
        let tag = Tag::from(<[u8; 16]>::try_from(&raw[12..28])?);
        let mut bytes = Zeroizing::new(raw[28..].to_vec());
        let cipher = Aes256Gcm::new((&*self.0).into());
        cipher
            .decrypt_in_place_detached(&nonce, context, &mut bytes, &tag)
            .map_err(|_| anyhow::anyhow!("cannot open workflow secret"))?;
        Value::decode(bytes)
    }
    /// Import/export the authenticated envelope used by the TypeScript
    /// runtime. In the Rust database we bind each one to its owner as well.
    pub fn to_typescript(&self, value: &str) -> Result<String> {
        self.seal(value, &[])
    }
    pub fn from_typescript(&self, encoded: &str) -> Result<Value> {
        self.open(encoded, &[])
    }
}

pub(crate) fn random_id() -> String {
    let mut raw = [0; 16];
    OsRng.fill_bytes(&mut raw);
    hex::encode(raw)
}
