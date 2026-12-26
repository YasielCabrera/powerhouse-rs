//! Keep app signing keys local. A new delegation switches the SDK's
//! session without replacing the store or changing existing signatures.
use super::{AppKey, CancellationToken, Claims, Config, Reactor, Runtime, now};
use anyhow::{Result, ensure};
use ph_signing::{Identity, User};
use std::path::PathBuf;

#[cfg(feature = "native")]
mod native;

impl Config {
    pub(super) fn check_binding(&self, key: &AppKey, claims: &Claims) -> Result<()> {
        ensure!(
            claims.app_key == key.did(),
            "credential was issued to another app key"
        );
        ensure!(
            claims.chain_id == self.chain_id as u64 && claims.network_id == self.network_id,
            "the credential is for the network {}:{}, and this profile uses {}:{}. Sign in on that network, or set node.chainId",
            claims.network_id,
            claims.chain_id,
            self.network_id,
            self.chain_id
        );
        ensure!(
            self.actor
                .as_ref()
                .is_none_or(|a| a.eq_ignore_ascii_case(&claims.address)),
            "account differs from the configured actor"
        );
        Ok(())
    }
    pub(super) fn signing_identity(&self, key: &AppKey, account: &Claims) -> Identity {
        Identity::from_key(
            key.signing_key(),
            &self.app_name,
            User {
                address: account.address.clone(),
                chain_id: self.chain_id as i32,
                network_id: self.network_id.clone(),
            },
        )
    }
    /// The reactor that signs for this account until `session` ends. A change of
    /// the file `member` ends it too.
    pub(super) fn session(
        &self,
        reactor: &Reactor,
        key: &AppKey,
        account: &Claims,
        session: &CancellationToken,
        member: Option<PathBuf>,
    ) -> Reactor {
        let cancel = session.clone();
        let identity = self.signing_identity(key, account);
        let expires = account.expires_at;
        let stamp = || {
            member
                .as_ref()
                .and_then(|file| std::fs::metadata(file).and_then(|m| m.modified()).ok())
        };
        let opened = stamp();
        reactor.with_author(identity, move || {
            ensure!(!cancel.is_cancelled(), "session ended");
            ensure!(
                expires.is_none_or(|t| t > now()),
                "wallet delegation expired, please sign in again"
            );
            if let Some(file) = &member {
                let modified = std::fs::metadata(file).and_then(|m| m.modified()).ok();
                ensure!(
                    modified == opened,
                    "profile changed, restart to use the current identity"
                );
            }
            Ok(())
        })
    }
}

impl Runtime {
    pub fn token_provider(
        &self,
        lifetime: u64,
        audience: Option<String>,
    ) -> impl Fn() -> Result<String> + Send + Sync + use<> {
        let guard = self.reactor().clone();
        let key = self.key.clone();
        let account = self.account.clone();
        move || {
            guard.check_author()?;
            bearer(&key, &account, lifetime, audience.as_deref())
        }
    }
}

fn bearer(key: &AppKey, account: &Claims, lifetime: u64, audience: Option<&str>) -> Result<String> {
    let now = now();
    let lifetime = account.expires_at.map_or(lifetime, |expiry| {
        lifetime.min(expiry.saturating_sub(now).max(0) as u64)
    });
    ensure!(lifetime > 0, "credential expired");
    Ok(key.bearer(
        &account.address,
        &account.network_id,
        account.chain_id,
        now,
        lifetime,
        audience,
    )?)
}
