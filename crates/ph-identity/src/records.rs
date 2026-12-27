//! The other records of a server's identity: its owner, the proof of its own
//! account, and the credentials that it keeps for an outage of Renown.
use crate::{
    Claims, IdentityError, Result, authorization::Owner, stored::failed, verify_credential,
    verify_issued_credential,
};
use ph_store::{Commit, Store, StoredRecord, transfer::Line};
use serde_json::{Value, json};
use std::{fmt, path::PathBuf, sync::Arc};

const RECORDS: &str = "identity.records";
const OWNER: &str = "owner";
const ACCOUNT: &str = "account";
/// The files that [`Records::take_over`] read, with their hashes.
#[cfg(not(target_arch = "wasm32"))]
const FILES: &str = "files";
const LIMIT: usize = 256 * 1024;

/// Where a server keeps these records.
#[derive(Clone)]
pub enum Records {
    /// Files in the data folder.
    Folder(PathBuf),
    /// Records in the store of the documents.
    Store(Arc<dyn Store>),
}
impl fmt::Debug for Records {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Folder(path) => f.debug_tuple("Folder").field(path).finish(),
            Self::Store(_) => f.write_str("Store"),
        }
    }
}

async fn get(store: &dyn Store, key: &str) -> Result<Option<Value>> {
    let record = store.get(RECORDS, key).await;
    Ok(record.map_err(failed)?.value)
}

impl Records {
    /// Where the record of the owner is, for an operator.
    pub fn owner_place(&self) -> String {
        match self {
            Self::Folder(folder) => folder.join("owner.json").display().to_string(),
            Self::Store(_) => format!("the record \"{OWNER}\" of the store"),
        }
    }
    /// The account that [`Self::claim_owner`] recorded, if any.
    pub async fn owner(&self) -> Result<Option<String>> {
        match self {
            Self::Folder(folder) => crate::local_owner(folder.join("owner.json")),
            Self::Store(store) => {
                let owner = get(store.as_ref(), OWNER).await?;
                owner.map(Owner::parse).transpose()
            }
        }
    }
    /// Record this verified account as the owner, unless there is one already.
    /// Returns the owner. Only for a host that nobody else can reach before
    /// its owner.
    pub async fn claim_owner(&self, verified: &Claims) -> Result<String> {
        let store = match self {
            Self::Folder(folder) => return Owner::claim(&folder.join("owner.json"), verified),
            Self::Store(store) => store,
        };
        let mine = Owner::of(verified)?;
        loop {
            let found = store.get(RECORDS, OWNER).await.map_err(failed)?;
            if let Some(owner) = found.value {
                return Owner::parse(owner);
            }
            let mut commit = Commit::default();
            commit.guard(RECORDS, OWNER, found.revision);
            commit.put(RECORDS, OWNER, json!(mine));
            match store.commit(commit).await {
                Ok(_) => return Ok(mine.owner),
                // Somebody else was first.
                Err(error) if error.is_conflict() => {}
                Err(error) => return Err(failed(error)),
            }
        }
    }
    /// Delete the credentials that an earlier start kept for an outage, because
    /// this one will not notice revocations for them any more.
    pub async fn forget_offline(&self) -> Result<()> {
        crate::offline::forget(self).await
    }
}

/// The proof of the own account, in the store of a server.
pub async fn stored_account(store: &dyn Store) -> Result<Option<Value>> {
    let proof = get(store, ACCOUNT).await?;
    if let Some(proof) = &proof {
        verify_issued_credential(proof)?;
    }
    Ok(proof)
}
/// Sign the server in with this proof, or out without one.
pub async fn store_account(
    store: &dyn Store,
    proof: Option<&Value>,
    app_did: &str,
    now: i64,
) -> Result<()> {
    if let Some(proof) = proof {
        check_account(proof, app_did, now)?;
    }
    let mut commit = Commit::default();
    commit
        .changes
        .push((RECORDS.into(), ACCOUNT.into(), proof.cloned()));
    store.commit(commit).await.map_err(failed)?;
    Ok(())
}
/// The line that deletes the stored account from an import, if it belongs to
/// another key. It could not sign this server in.
pub async fn foreign_account(store: &dyn Store, app_did: &str) -> Result<Option<Line>> {
    let found = store.get(RECORDS, ACCOUNT).await.map_err(failed)?;
    let foreign = |proof: Value| proof["credentialSubject"]["id"] != app_did;
    Ok(found.value.is_some_and(foreign).then(|| {
        Line::Record(StoredRecord {
            namespace: RECORDS.into(),
            key: ACCOUNT.into(),
            revision: found.revision + 1,
            value: None,
        })
    }))
}
/// Whether this proof can sign in the app key now.
pub(crate) fn check_account(proof: &Value, app_did: &str, now: i64) -> Result<Claims> {
    let claims = verify_credential(proof, now)?;
    if claims.app_key != app_did {
        return Err(IdentityError::Subject);
    }
    if proof.to_string().len() > LIMIT {
        return Err(IdentityError::Proof);
    }
    Ok(claims)
}

#[cfg(not(target_arch = "wasm32"))]
mod files {
    use super::*;
    use crate::{
        credentials::{MAX_REGISTRY_BYTES, Registry},
        offline,
        stored::{CHANGES, GRANTS, ISSUED, SIGNED, USERS, all},
    };
    use ph_store::Entry;
    use sha2::{Digest, Sha256};
    use std::{collections::BTreeMap, path::Path};
    use zeroize::Zeroizing;

    const NAMES: [&str; 4] = [
        "credentials.json",
        "member.json",
        "owner.json",
        offline::FILE,
    ];

    const IDENTITY: [(&str, &str); 3] = [CHANGES, (RECORDS, OWNER), (RECORDS, ACCOUNT)];

    /// Whether this store has an account, an owner or accepted credentials.
    pub async fn has_identity(store: &dyn Store) -> Result<bool> {
        if get(store, ACCOUNT)
            .await?
            .or(get(store, OWNER).await?)
            .is_some()
        {
            return Ok(true);
        }
        let mut found = false;
        let mut each = |_, _: Entry| found = true;
        let accepted = store.visit(&[all(GRANTS), all(USERS)], &mut each).await;
        accepted.map_err(failed)?;
        Ok(found)
    }
    /// Move the identity files of this folder into the store, for a server that
    /// changes its setting. The caller must be the only writer of the store.
    ///
    /// The files stay under another name, so that nobody takes them for the
    /// valid ones later. A crash can leave them after the commit, and the next
    /// call then only renames them. Returns the names of the files.
    pub async fn take_over(folder: &Path, store: &dyn Store) -> Result<Vec<&'static str>> {
        let paths = NAMES.map(|name| (name, folder.join(name)));
        let mut found = vec![];
        // An older command that still writes to a file waits until the end.
        let mut locks = vec![];
        // Do not create a lock for a file that does not exist.
        for (name, path) in paths.iter().filter(|(_, path)| path.exists()) {
            let file = crate::LockedFile::acquire(path)?;
            if let Some(bytes) = file.read(MAX_REGISTRY_BYTES)? {
                found.push((*name, path, bytes));
                locks.push(file);
            }
        }
        let taken = store.get(RECORDS, FILES).await.map_err(failed)?;
        let mut occupied = taken.value.is_some();
        for (namespace, key) in IDENTITY {
            occupied |= store.get(namespace, key).await.map_err(failed)?.revision > 0;
        }
        // A command without the setting creates a file that accepts nobody. It
        // says nothing against the identity in the store.
        if let Some(at) = found.iter().position(|(name, ..)| *name == NAMES[0])
            && occupied
            && Registry::parse(&found[at].2)?.is_empty()
        {
            found.remove(at);
            locks.remove(at).remove()?;
        }
        let Some((_, first, _)) = found.first() else {
            return Ok(vec![]);
        };
        let hashes: BTreeMap<&str, String> = found
            .iter()
            .map(|(name, _, bytes)| (*name, hex::encode(Sha256::digest(bytes))))
            .collect();
        if let Some(taken) = taken.value {
            for (name, path, _) in &found {
                if taken[*name] != hashes[name].as_str() {
                    return Err(IdentityError::Occupied((*path).clone()));
                }
            }
        } else {
            let mut commit = Commit::default();
            commit.guard(RECORDS, FILES, taken.revision);
            commit.put(RECORDS, FILES, json!(hashes));
            for (name, path, bytes) in &found {
                add(name, bytes, &mut commit).map_err(|error| {
                    tracing::error!("{} is not valid: {error}", path.display());
                    error
                })?;
            }
            // Never replace the identity that a store already has.
            for (namespace, key) in IDENTITY {
                commit.guard(namespace, key, 0);
            }
            match store.commit(commit).await {
                Ok(_) => {}
                Err(error) if error.is_conflict() => {
                    return Err(IdentityError::Occupied((*first).clone()));
                }
                Err(error) => return Err(failed(error)),
            }
        }
        for (name, path, _) in &found {
            std::fs::rename(path, folder.join(format!("{name}.moved")))?;
        }
        Ok(found.into_iter().map(|(name, ..)| name).collect())
    }
    /// Add the identity in this store to the first commit of a new one.
    pub async fn copy_identity(from: &dyn Store, to: &mut Commit) -> Result<()> {
        let names = [
            RECORDS,
            GRANTS,
            ISSUED,
            USERS,
            SIGNED,
            offline::KEPT,
            CHANGES.0,
        ];
        let mut each = |range, Entry { key, value, .. }: Entry| {
            let name: &str = names[range];
            if name != CHANGES.0 || key == CHANGES.1 {
                to.put(name, key, value);
            }
        };
        from.visit(&names.map(all), &mut each).await.map_err(failed)
    }
    fn add(name: &str, bytes: &Zeroizing<Vec<u8>>, commit: &mut Commit) -> Result<()> {
        let parse = || serde_json::from_slice(bytes).map_err(|_| IdentityError::Unavailable);
        match name {
            "credentials.json" => {
                Registry::parse(bytes)?.changes(&Registry::default(), commit)?;
                commit.put(CHANGES.0, CHANGES.1, 1.into());
            }
            "member.json" => {
                let proof: Value = parse()?;
                if !proof.is_null() {
                    verify_issued_credential(&proof)?;
                    commit.put(RECORDS, ACCOUNT, proof);
                }
            }
            "owner.json" => {
                let owner = Owner::parse(parse()?)?;
                commit.put(RECORDS, OWNER, json!({ "owner": owner }));
            }
            _ => offline::add(bytes, commit)?,
        }
        Ok(())
    }
}
#[cfg(not(target_arch = "wasm32"))]
pub use files::{copy_identity, has_identity, take_over};
