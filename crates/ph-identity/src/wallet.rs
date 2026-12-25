//! Powerhouse desktop Web3 V3 files and short-lived Renown app credentials.
//! This module never exposes a wallet secret to an application or model.
use crate::{
    Claims, IdentityError, Result, key::store::LockedFile, verify_credential,
    verify_issued_credential,
};
use aes::cipher::{KeyIvInit, StreamCipher};
use chrono::{Days, SecondsFormat, Utc};
use k256::{
    ecdsa::SigningKey,
    elliptic_curve::rand_core::{OsRng, RngCore},
};
use serde_json::{Value, json};
use sha3::{Digest, Keccak256};
use std::path::{Path, PathBuf};
use subtle::ConstantTimeEq;
use uuid::Uuid;
use zeroize::Zeroizing;

type Cipher = ctr::Ctr128BE<aes::Aes128>;
const LIMIT: u64 = 256 * 1024;
const LOG_N: u8 = 18;
/// Wallets write 262,144 iterations or less, and advice for new passwords is
/// 600,000. A file with more than this could keep the computer busy for long.
const MAX_ITERATIONS: u32 = 10_000_000;

/// How a keystore turns the password into a key. Only work that ends soon.
enum Kdf {
    Scrypt { log_n: u8 },
    Pbkdf2 { iterations: u32 },
}
impl Kdf {
    fn read(crypto: &Value) -> Result<Self> {
        let params = &crypto["kdfparams"];
        let number = |name: &str| params[name].as_u64().ok_or(IdentityError::Keystore);
        if number("dklen")? != 32 {
            return Err(IdentityError::Keystore);
        }
        match crypto["kdf"].as_str() {
            Some("scrypt") => {
                let n = number("n")?;
                if number("r")? != 8
                    || number("p")? != 1
                    || !n.is_power_of_two()
                    || !(2..=1 << LOG_N).contains(&n)
                {
                    return Err(IdentityError::Keystore);
                }
                Ok(Self::Scrypt {
                    log_n: n.ilog2() as u8,
                })
            }
            Some("pbkdf2") if params["prf"] == "hmac-sha256" => {
                let iterations = u32::try_from(number("c")?)
                    .ok()
                    .filter(|c| (1..=MAX_ITERATIONS).contains(c))
                    .ok_or(IdentityError::Keystore)?;
                Ok(Self::Pbkdf2 { iterations })
            }
            _ => Err(IdentityError::Keystore),
        }
    }
    fn derive(&self, password: &str, salt: &[u8]) -> Result<Zeroizing<[u8; 32]>> {
        let mut key = Zeroizing::new([0; 32]);
        match *self {
            Self::Scrypt { log_n } => {
                let params =
                    scrypt::Params::new(log_n, 8, 1, 32).map_err(|_| IdentityError::Keystore)?;
                scrypt::scrypt(password.as_bytes(), salt, &params, &mut key[..])
                    .map_err(|_| IdentityError::Keystore)?;
            }
            Self::Pbkdf2 { iterations } => pbkdf2::pbkdf2_hmac::<sha2::Sha256>(
                password.as_bytes(),
                salt,
                iterations,
                &mut key[..],
            ),
        }
        Ok(key)
    }
}
fn mac(key: &[u8], ciphertext: &[u8]) -> [u8; 32] {
    Keccak256::new()
        .chain_update(&key[16..])
        .chain_update(ciphertext)
        .finalize()
        .into()
}
fn convert(key: &[u8], iv: &[u8; 16], block: &mut [u8; 32]) {
    Cipher::new((&key[..16]).into(), iv.into()).apply_keystream(block);
}
fn bytes<const N: usize>(v: &Value) -> Result<[u8; N]> {
    let mut out = [0; N];
    hex::decode_to_slice(v.as_str().ok_or(IdentityError::Keystore)?, &mut out)
        .map_err(|_| IdentityError::Keystore)?;
    Ok(out)
}

/// A wallet is unlocked just long enough to sign a delegation to an app key.
pub struct Wallet(SigningKey);
impl Wallet {
    pub fn address(&self) -> String {
        let point = self.0.verifying_key().to_encoded_point(false);
        let hash = Keccak256::digest(&point.as_bytes()[1..]);
        format!("0x{}", hex::encode(&hash[12..]))
    }
    /// Create a new owner-only key file. Never replaces an existing key.
    pub fn create(path: impl AsRef<Path>, password: &str) -> Result<Self> {
        if password.is_empty() {
            return Err(IdentityError::Unlock);
        }
        let target = LockedFile::acquire(path.as_ref())?;
        if target.read(LIMIT)?.is_some() {
            return Err(IdentityError::AlreadyExists);
        }
        let wallet = Self(SigningKey::random(&mut OsRng));
        let mut salt = [0; 32];
        let mut iv = [0; 16];
        OsRng.fill_bytes(&mut salt);
        OsRng.fill_bytes(&mut iv);
        let derived = Kdf::Scrypt { log_n: LOG_N }.derive(password, &salt)?;
        let mut block = Zeroizing::new(<[u8; 32]>::from(wallet.0.to_bytes()));
        convert(&derived[..], &iv, &mut block);
        let record = json!({
            "version":3,"id":Uuid::new_v4().to_string(),"address":&wallet.address()[2..],
            "crypto":{"cipher":"aes-128-ctr","cipherparams":{"iv":hex::encode(iv)},
                "ciphertext":hex::encode(&block[..]),"kdf":"scrypt",
                "kdfparams":{"n":1_u32<<LOG_N,"r":8,"p":1,"dklen":32,"salt":hex::encode(salt)},
                "mac":hex::encode(mac(&derived[..],&block[..]))}
        });
        target.write(&serde_json::to_vec_pretty(&record).map_err(|_| IdentityError::Keystore)?)?;
        Ok(wallet)
    }
    /// Read a Web3 V3 keystore of the desktop app or another wallet. Bound the
    /// work before deriving a key and authenticate the ciphertext before
    /// passing it to the signer.
    pub fn open(path: impl AsRef<Path>, password: &str) -> Result<Self> {
        let data = LockedFile::acquire(path.as_ref())?
            .read(LIMIT)?
            .ok_or_else(|| std::io::Error::from(std::io::ErrorKind::NotFound))?;
        let value: Value = serde_json::from_slice(&data).map_err(|_| IdentityError::Keystore)?;
        // Some wallets write the name with a capital letter.
        let c = value.get("crypto").unwrap_or(&value["Crypto"]);
        if value["version"] != 3 || c["cipher"] != "aes-128-ctr" {
            return Err(IdentityError::Keystore);
        }
        let kdf = Kdf::read(c)?;
        let iv = bytes::<16>(&c["cipherparams"]["iv"])?;
        // The definition sets no length, and 16 bytes are common too.
        let salt = c["kdfparams"]["salt"]
            .as_str()
            .and_then(|text| hex::decode(text).ok())
            .ok_or(IdentityError::Keystore)?;
        let check = bytes::<32>(&c["mac"])?;
        let mut block = Zeroizing::new(bytes::<32>(&c["ciphertext"])?);
        let key = kdf.derive(password, &salt)?;
        if !bool::from(check.ct_eq(&mac(&key[..], &block[..]))) {
            return Err(IdentityError::Unlock);
        }
        convert(&key[..], &iv, &mut block);
        let wallet = Self(SigningKey::from_slice(&block[..]).map_err(|_| IdentityError::Unlock)?);
        // The format does not require an address. If it has one, it must match.
        let own = wallet.address();
        let named = value["address"].as_str();
        if !value["address"].is_null()
            && !named.is_some_and(|s| s.trim_start_matches("0x").eq_ignore_ascii_case(&own[2..]))
        {
            return Err(IdentityError::Unlock);
        }
        Ok(wallet)
    }
    pub fn delegate(&self, app_did: &str, app: &str, chain_id: u64, days: u32) -> Result<Value> {
        crate::key::verifying_key(app_did)?;
        if app.trim().is_empty() || chain_id == 0 || days == 0 {
            return Err(IdentityError::Subject);
        }
        let now = Utc::now();
        let end = now
            .checked_add_days(Days::new(days.into()))
            .ok_or(IdentityError::Time)?;
        let start = now.to_rfc3339_opts(SecondsFormat::Millis, true);
        let address = self.address();
        let issuer = format!("did:pkh:eip155:{chain_id}:{address}");
        let fields = |values: &[(&str, &str)]| {
            values
                .iter()
                .map(|(name, ty)| json!({"name":name,"type":ty}))
                .collect::<Vec<_>>()
        };
        let types = json!({
            "EIP712Domain":fields(&[("version","string"),("chainId","uint256")]),
            "VerifiableCredential":fields(&[("@context","string[]"),("type","string[]"),("id","string"),("issuer","Issuer"),("credentialSubject","CredentialSubject"),("credentialSchema","CredentialSchema"),("issuanceDate","string"),("expirationDate","string")]),
            "CredentialSchema":fields(&[("id","string"),("type","string")]),
            "CredentialSubject":fields(&[("app","string"),("id","string")]),
            "Issuer":fields(&[("id","string"),("ethereumAddress","string")])
        });
        let mut vc = json!({
            "@context":["https://www.w3.org/2018/credentials/v1"],"type":["VerifiableCredential","RenownCredential"],
            "id":format!("urn:uuid:{}",Uuid::new_v4()),"issuer":{"id":issuer,"ethereumAddress":address},
            "credentialSubject":{"id":app_did,"app":app},
            "credentialSchema":{"id":"https://renown.id/schemas/renown-credential/v1","type":"JsonSchemaValidator2018"},
            "issuanceDate":start,"expirationDate":end.to_rfc3339_opts(SecondsFormat::Millis,true),
            "proof":{"type":"EthereumEip712Signature2021","created":start,"verificationMethod":issuer,"proofPurpose":"assertionMethod",
                "proofValue":"","ethereumAddress":address,"eip712":{"domain":{"version":"1","chainId":chain_id},"types":types,"primaryType":"VerifiableCredential"}}
        });
        vc["proof"]["proofValue"] = crate::proof::sign_credential(&vc, chain_id, &self.0)?.into();
        verify_credential(&vc, now.timestamp())?;
        Ok(vc)
    }
}

/// An active app delegation is separate from a Switchboard's admission
/// registry. An imported credential never adds a trusted server account.
#[derive(Clone)]
pub struct Profile(PathBuf);
impl Profile {
    pub fn at(path: impl Into<PathBuf>) -> Self {
        Self(path.into())
    }
    pub fn read(&self) -> Result<Option<Value>> {
        let Some(data) = LockedFile::acquire(&self.0)?.read(LIMIT)? else {
            return Ok(None);
        };
        let proof: Value = serde_json::from_slice(&data).map_err(|_| IdentityError::Proof)?;
        if proof.is_null() {
            return Ok(None);
        }
        verify_issued_credential(&proof)?;
        Ok(Some(proof))
    }
    pub fn activate(&self, proof: &Value, app_did: &str, now: i64) -> Result<Claims> {
        let claims = verify_credential(proof, now)?;
        if claims.app_key != app_did {
            return Err(IdentityError::Subject);
        }
        let data = serde_json::to_vec(proof).map_err(|_| IdentityError::Proof)?;
        if data.len() as u64 > LIMIT {
            return Err(IdentityError::Proof);
        }
        LockedFile::acquire(&self.0)?.write(&data)?;
        Ok(claims)
    }
    pub fn deactivate(&self) -> Result<()> {
        LockedFile::acquire(&self.0)?.write(b"null")
    }
    /// Write what `read` gave earlier, also after its time ended.
    pub fn restore(&self, proof: Option<&Value>) -> Result<()> {
        let data = serde_json::to_vec(&proof).map_err(|_| IdentityError::Proof)?;
        LockedFile::acquire(&self.0)?.write(&data)
    }
    /// Sign out if the credential belongs to this app key, and keep it at
    /// `target` as a proof for the operations that the key signed.
    pub fn retire(&self, app_did: &str, target: impl AsRef<Path>) -> Result<bool> {
        let file = LockedFile::acquire(&self.0)?;
        let Some(data) = file.read(LIMIT)? else {
            return Ok(false);
        };
        let proof: Value = serde_json::from_slice(&data).map_err(|_| IdentityError::Proof)?;
        if proof["credentialSubject"]["id"] != app_did {
            return Ok(false);
        }
        LockedFile::acquire(target.as_ref())?.write(&data)?;
        file.write(b"null")?;
        Ok(true)
    }
    /// Merge with the file used by the TypeScript desktop credential keep.
    pub fn share(&self, target: impl AsRef<Path>, now: i64) -> Result<Claims> {
        let proof = self.read()?.ok_or(IdentityError::NotAdmitted)?;
        let claims = verify_credential(&proof, now)?;
        let id = format!(
            "{}|{}|{}",
            claims.address.to_lowercase(),
            claims.chain_id,
            claims.app_key
        );
        let file = LockedFile::acquire(target.as_ref())?;
        let mut entries = match file.read(16 * 1024 * 1024)? {
            Some(data) => serde_json::from_slice::<serde_json::Map<String, Value>>(&data)
                .map_err(|_| IdentityError::Proof)?,
            None => Default::default(),
        };
        if !entries.iter().all(|(key, value)| {
            key.matches('|').count() == 2 && value["credentialSubject"]["id"].is_string()
        }) {
            return Err(IdentityError::Unavailable);
        }
        entries.insert(id, proof);
        file.write(&serde_json::to_vec_pretty(&entries).map_err(|_| IdentityError::Proof)?)?;
        Ok(claims)
    }
}
