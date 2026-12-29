use crate::{IdentityError, Result};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use p256::{
    ecdsa::{SigningKey, VerifyingKey},
    elliptic_curve::rand_core::OsRng,
    pkcs8::{DecodePrivateKey, EncodePrivateKey},
};
use serde_json::{Value, json};
use std::path::Path;

/// Application signing material. [`AppKey::key_pair`] alone gives out the
/// private part. Hosts can inject their own protected signing key at startup.
#[derive(Clone)]
pub struct AppKey {
    key: SigningKey,
    did: String,
}

impl AppKey {
    pub fn generate() -> Self {
        Self::from_signing_key(SigningKey::random(&mut OsRng))
    }

    pub fn from_signing_key(key: SigningKey) -> Self {
        let point = key.verifying_key().to_encoded_point(true);
        let did = format!(
            "did:key:z{}",
            bs58::encode([&[0x80, 0x24], point.as_bytes()].concat()).into_string()
        );
        Self { key, did }
    }

    /// Read the key pair that the TypeScript host takes from
    /// `PH_RENOWN_PRIVATE_KEY`: JSON Web Keys, alone or under `keyPair`.
    /// The error never repeats the text, because the text is a secret.
    pub fn from_key_pair(json: &str) -> Result<Self> {
        let value: Value = serde_json::from_str(json).map_err(|_| IdentityError::Key)?;
        let pair = value.get("keyPair").unwrap_or(&value);
        let private = &pair["privateKey"];
        let field = |name: &str| private[name].as_str().ok_or(IdentityError::Key);
        if field("kty")? != "EC" || field("crv")? != "P-256" {
            return Err(IdentityError::Key);
        }
        let secret = zeroize::Zeroizing::new(
            URL_SAFE_NO_PAD
                .decode(field("d")?)
                .map_err(|_| IdentityError::Key)?,
        );
        let key = SigningKey::from_slice(&secret).map_err(|_| IdentityError::Key)?;
        let key = Self::from_signing_key(key);
        let public = key.public_jwk();
        if ["x", "y"]
            .iter()
            .any(|name| pair["publicKey"][name] != public[name])
        {
            return Err(IdentityError::Key);
        }
        Ok(key)
    }

    /// The text that [`AppKey::from_key_pair`] reads. It is a secret.
    pub fn key_pair(&self) -> zeroize::Zeroizing<String> {
        let secret = zeroize::Zeroizing::new(self.key.to_bytes().to_vec());
        let public = self.public_jwk();
        let mut private = public.clone();
        // Other programs refuse to sign with a key that can only verify.
        private["key_ops"] = json!(["sign"]);
        private["d"] = json!(URL_SAFE_NO_PAD.encode(&secret));
        json!({"privateKey": private, "publicKey": public})
            .to_string()
            .into()
    }

    pub fn did(&self) -> &str {
        &self.did
    }

    pub fn signing_key(&self) -> SigningKey {
        self.key.clone()
    }

    pub fn public_jwk(&self) -> Value {
        let point = self.key.verifying_key().to_encoded_point(false);
        let bytes = point.as_bytes();
        json!({
            "kty": "EC",
            "crv": "P-256",
            "x": URL_SAFE_NO_PAD.encode(&bytes[1..33]),
            "y": URL_SAFE_NO_PAD.encode(&bytes[33..]),
            "ext": true,
            "key_ops": ["verify"]
        })
    }

    /// Load a PKCS#8 key or create it, atomically, in a trusted directory.
    /// Existing malformed or inaccessible files are never silently replaced.
    pub fn open_or_create(path: impl AsRef<Path>) -> Result<Self> {
        Self::load(path.as_ref(), false)
    }

    /// Atomically replace the key. Hosts separately revoke the previous DID
    /// in the account registry and reconnect sessions using it.
    pub fn rotate(path: impl AsRef<Path>) -> Result<Self> {
        Self::load(path.as_ref(), true)
    }

    /// Atomically store this key in place of the key at `path`.
    pub fn replace(&self, path: impl AsRef<Path>) -> Result<()> {
        self.write(&store::LockedFile::acquire(path.as_ref())?)
    }
    /// Store this key at `path`, unless a key exists there. Returns the key
    /// that `path` has now.
    pub fn install(&self, path: impl AsRef<Path>) -> Result<Self> {
        let file = store::LockedFile::acquire(path.as_ref())?;
        if let Some(bytes) = file.read(4096)? {
            let key = SigningKey::from_pkcs8_der(&bytes).map_err(|_| IdentityError::Key)?;
            return Ok(Self::from_signing_key(key));
        }
        self.write(&file)?;
        Ok(self.clone())
    }
    fn write(&self, file: &store::LockedFile) -> Result<()> {
        let bytes = self.key.to_pkcs8_der().map_err(|_| IdentityError::Key)?;
        file.write(bytes.as_bytes())
    }

    fn load(path: &Path, rotate: bool) -> Result<Self> {
        let file = store::LockedFile::acquire(path)?;
        if let Some(bytes) = file.read(4096)? {
            let key = SigningKey::from_pkcs8_der(&bytes).map_err(|_| IdentityError::Key)?;
            if !rotate {
                return Ok(Self::from_signing_key(key));
            }
        }
        let fresh = Self::generate();
        fresh.write(&file)?;
        Ok(fresh)
    }
}

pub(crate) fn verifying_key(did: &str) -> Result<VerifyingKey> {
    let encoded = did
        .strip_prefix("did:key:z")
        .filter(|encoded| encoded.len() <= 48)
        .ok_or(IdentityError::Key)?;
    let mut bytes = [0; 35];
    let count = bs58::decode(encoded)
        .onto(&mut bytes[..])
        .map_err(|_| IdentityError::Key)?;
    if count != bytes.len() || bytes[..2] != [0x80, 0x24] || !matches!(bytes[2], 2 | 3) {
        return Err(IdentityError::Key);
    }
    VerifyingKey::from_sec1_bytes(&bytes[2..]).map_err(|_| IdentityError::Key)
}

pub(crate) mod store {
    use crate::{IdentityError, Result};
    use std::{
        fs::{File, OpenOptions},
        io::{ErrorKind, Read, Write},
        path::{Path, PathBuf},
    };
    use zeroize::Zeroizing;

    /// What tells one state of a file from another: which file it is, its size
    /// and its times.
    pub(crate) type Version = [u64; 7];
    /// How many seconds a file must be unchanged before its version counts.
    #[cfg(any(unix, windows))]
    const STILL: i64 = 2;

    /// A file before its content is read.
    pub(crate) struct Found {
        file: File,
        /// Any later change gives another version. There is none for a file
        /// that changed just now, because the next change could have the same
        /// time and even the same number of the file. There is also none where
        /// the file system does not say enough.
        pub version: Option<Version>,
    }
    impl Found {
        pub fn read(self, max_bytes: u64) -> Result<Zeroizing<Vec<u8>>> {
            let size = self.file.metadata()?.len();
            if size > max_bytes {
                return Err(IdentityError::Unavailable);
            }
            let mut bytes = Zeroizing::new(Vec::with_capacity(size as usize + 1));
            self.file.take(max_bytes + 1).read_to_end(&mut bytes)?;
            if bytes.len() as u64 > max_bytes {
                return Err(IdentityError::Unavailable);
            }
            Ok(bytes)
        }
    }

    /// `changed` is the time of the last change in seconds since 1970.
    #[cfg(any(unix, windows))]
    fn is_still(changed: i64) -> bool {
        let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH);
        // Both are whole seconds, so a difference of 3 is more than 2 seconds.
        now.is_ok_and(|now| now.as_secs() as i64 - changed > STILL)
    }
    #[cfg(unix)]
    fn version(file: &File) -> Option<Version> {
        version_of(&file.metadata().ok()?)
    }
    /// The version of the file at this path, which nobody has to open. A link has
    /// another one than its file.
    #[cfg(unix)]
    pub(crate) fn version_at(path: &Path) -> Option<Version> {
        version_of(&std::fs::symlink_metadata(path).ok()?)
    }
    #[cfg(unix)]
    fn version_of(meta: &std::fs::Metadata) -> Option<Version> {
        use std::os::unix::fs::MetadataExt;
        // Unlike the time of the content, a program cannot set this one.
        is_still(meta.ctime()).then(|| {
            [
                meta.dev(),
                meta.ino(),
                meta.len(),
                meta.mtime() as u64,
                meta.mtime_nsec() as u64,
                meta.ctime() as u64,
                meta.ctime_nsec() as u64,
            ]
        })
    }
    #[cfg(windows)]
    fn version(file: &File) -> Option<Version> {
        let (version, changed) = crate::acl::version(file)?;
        is_still(changed).then_some(version)
    }
    #[cfg(not(any(unix, windows)))]
    fn version(_: &File) -> Option<Version> {
        None
    }

    /// Serialize read-modify-write cycles using a stable sibling lock. Replacing
    /// the contents atomically leaves the lock inode untouched.
    pub struct LockedFile<'a> {
        path: &'a Path,
        _guard: File,
    }

    impl<'a> LockedFile<'a> {
        pub fn acquire(path: &'a Path) -> Result<Self> {
            let mut lock_name = path.as_os_str().to_os_string();
            lock_name.push(".lock");
            let guard = open(&PathBuf::from(lock_name), true)?;
            guard.lock()?;
            Ok(Self {
                path,
                _guard: guard,
            })
        }

        pub fn read(&self, max_bytes: u64) -> Result<Option<Zeroizing<Vec<u8>>>> {
            self.find()?.map(|found| found.read(max_bytes)).transpose()
        }
        /// The file, if it exists. On Windows nobody can replace it before this
        /// value is gone.
        pub(crate) fn find(&self) -> Result<Option<Found>> {
            match open(self.path, false) {
                Ok(file) => Ok(Some(Found {
                    version: version(&file),
                    file,
                })),
                Err(IdentityError::Io(e)) if e.kind() == ErrorKind::NotFound => Ok(None),
                Err(other) => Err(other),
            }
        }

        /// Delete the file and keep its lock.
        pub fn remove(&self) -> Result<()> {
            match std::fs::remove_file(self.path) {
                Err(e) if e.kind() != ErrorKind::NotFound => Err(e.into()),
                _ => Ok(()),
            }
        }

        pub fn write(&self, bytes: &[u8]) -> Result<()> {
            let parent = self
                .path
                .parent()
                .filter(|p| !p.as_os_str().is_empty())
                .unwrap_or(Path::new("."));
            #[cfg(not(target_arch = "wasm32"))]
            let mut tmp = crate::private::temporary_in(parent)?;
            #[cfg(target_arch = "wasm32")]
            let mut tmp = tempfile::NamedTempFile::new_in(parent)?;
            tmp.write_all(bytes)?;
            tmp.as_file().sync_all()?;
            tmp.persist(self.path).map_err(|e| e.error)?;
            #[cfg(unix)]
            File::open(parent)?.sync_all()?;
            Ok(())
        }
    }

    fn open(path: &Path, create: bool) -> Result<File> {
        #[cfg(windows)]
        if create {
            return checked(path, crate::acl::open(path, false)?);
        }
        let mut options = OpenOptions::new();
        options.read(true).write(create).create(create);
        #[cfg(unix)]
        {
            use rustix::fs::OFlags;
            use std::os::unix::fs::OpenOptionsExt;
            options
                .mode(0o600)
                .custom_flags((OFlags::NOFOLLOW | OFlags::NONBLOCK).bits() as i32);
        }
        #[cfg(windows)]
        {
            use std::os::windows::fs::OpenOptionsExt;
            // FILE_FLAG_OPEN_REPARSE_POINT prevents following Windows symlinks.
            options.custom_flags(0x00200000);
        }
        checked(path, options.open(path)?)
    }

    fn checked(path: &Path, file: File) -> Result<File> {
        let meta = file.metadata()?;
        if !meta.is_file() {
            return Err(IdentityError::Permissions(path.to_owned()));
        }
        #[cfg(windows)]
        {
            use std::os::windows::fs::MetadataExt;
            const FILE_ATTRIBUTE_REPARSE_POINT: u32 = 0x400;
            if meta.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
                return Err(IdentityError::Permissions(path.to_owned()));
            }
            if !crate::acl::stores_lists(&file) {
                crate::private::warn_unlimited(path);
            } else if !crate::acl::private(&file)? {
                return Err(IdentityError::Permissions(path.to_owned()));
            }
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            if meta.mode() & 0o077 != 0
                || meta.uid() != rustix::process::geteuid().as_raw()
                || meta.nlink() != 1
            {
                return Err(IdentityError::Permissions(path.to_owned()));
            }
        }
        Ok(file)
    }
}
