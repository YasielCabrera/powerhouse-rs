//! Each account has its own documents, as in the packaged site of Connect.
//! What a person made without a sign-in stays in the workspace of the guest,
//! and it is there again after a sign-out.
//!
//! The first workspace of a profile is directly in its folder, where earlier
//! versions had the only one. The others are in `accounts/`.
use crate::runtime::{Claims, Config, verify_credential};
use anyhow::{Context, Result};
use ph_identity::{private, verify_issued_credential};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{io::Write, path::PathBuf};

const FILE: &str = "accounts.json";
const FOLDER: &str = "accounts";
const GUEST: &str = "guest";

#[derive(Serialize, Deserialize)]
struct Known {
    /// Whose documents are directly in the folder of the profile.
    first: String,
}

/// Whether the store of this profile can be another one for each account.
pub(crate) fn separate(config: &Config) -> bool {
    // A configured actor is the only account of its profile.
    config.clearable().is_ok() && config.actor.is_none()
}
fn name(account: Option<&Claims>) -> String {
    account.map_or_else(
        || GUEST.into(),
        |account| {
            let address = account.address.to_lowercase();
            let account = format!("{}:{}:{address}", account.network_id, account.chain_id);
            ph_packages::sha256(account.as_bytes())[..32].into()
        },
    )
}
/// Whose documents are directly in the folder. In a new profile, or in one of
/// an earlier version, this is the person who uses it now.
fn first(config: &Config, now: Option<&Claims>) -> Result<String> {
    let path = config.data_dir.join(FILE);
    match std::fs::read(&path) {
        Ok(bytes) => {
            let known: Known = serde_json::from_slice(&bytes)
                .with_context(|| format!("{} is damaged", path.display()))?;
            return Ok(known.first);
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => (),
        Err(error) => {
            return Err(error).with_context(|| format!("could not read {}", path.display()));
        }
    }
    let used = config.data_dir.join("reactor.sqlite3").exists();
    let first = name(now.filter(|_| used));
    config.directory()?;
    let mut file = private::temporary_in(&config.data_dir)?;
    let known = Known { first };
    file.write_all(&serde_json::to_vec(&known)?)?;
    file.as_file().sync_all()?;
    file.persist(&path)?;
    Ok(known.first)
}
/// The account that is signed in now, also after its time ended.
fn now(config: &Config) -> Result<Option<Claims>> {
    let proof = config.profile().read()?;
    Ok(proof.as_ref().map(verify_issued_credential).transpose()?)
}
/// The folder of the documents of this account, or of the guest. None is the
/// folder of the profile.
fn folder(config: &Config, first: &str, account: Option<&Claims>) -> Option<PathBuf> {
    let wanted = name(account);
    (wanted != first).then(|| config.data_dir.join(FOLDER).join(wanted))
}
/// Use the documents of the account that is signed in now.
pub(crate) fn follow(config: &mut Config) -> Result<()> {
    let now = now(config)?;
    let first = first(config, now.as_ref())?;
    config.documents = folder(config, &first, now.as_ref());
    Ok(())
}
/// Whose documents a person gets with this credential, or without one.
pub(crate) fn next(config: &Config, proof: Option<&Value>) -> Result<Option<PathBuf>> {
    let account = proof
        .map(|proof| verify_credential(proof, crate::runtime::now()))
        .transpose()?;
    let first = first(config, now(config)?.as_ref())?;
    Ok(folder(config, &first, account.as_ref()))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn account(address: &str) -> Claims {
        Claims {
            address: address.into(),
            app_key: "did:key:a".into(),
            network_id: "eip155".into(),
            chain_id: 1,
            expires_at: None,
        }
    }

    #[test]
    fn an_earlier_profile_keeps_its_documents_for_its_account() -> Result<()> {
        let (ada, eve) = (account("0xAB"), account("0xcd"));
        for used in [false, true] {
            let dir = tempfile::tempdir()?;
            let config = Config::at(dir.path());
            if used {
                std::fs::write(dir.path().join("reactor.sqlite3"), "")?;
            }
            // Ada is signed in when the new version starts for the first time.
            let known = first(&config, Some(&ada))?;
            let of_ada = folder(&config, &known, Some(&ada));
            let of_guest = folder(&config, &known, None);
            assert_eq!(of_ada.is_none(), used);
            assert_eq!(of_guest.is_none(), !used);
            let of_eve = folder(&config, &known, Some(&eve)).unwrap();
            assert!(of_eve.starts_with(dir.path().join("accounts")));
            // The next starts have the same answer, whoever is there then, and
            // also for another spelling of the address.
            for now in [None, Some(&eve)] {
                assert_eq!(first(&config, now)?, known);
            }
            let same = Some(account("0xab"));
            assert_eq!(folder(&config, &known, same.as_ref()), of_ada);
            assert_ne!(Some(of_eve), of_ada.or(of_guest));
        }
        Ok(())
    }

    #[test]
    fn some_profiles_have_one_store() {
        let mut config = Config::at("data");
        assert!(separate(&config));
        config.actor = Some("0x".into());
        assert!(!separate(&config));
        assert!(!separate(&Config::in_memory()));
        config = Config::at("data");
        config.postgres_env = Some("DATABASE".into());
        assert!(!separate(&config));
    }
}
