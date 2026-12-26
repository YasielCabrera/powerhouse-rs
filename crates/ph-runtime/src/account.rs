//! Keep app signing keys local. A new delegation switches the SDK's
//! session without replacing the store or changing existing signatures.
use super::{
    AppKey, Builder, CancellationToken, Claims, Client, Config, Profile, Reactor, Runtime, Wallet,
    management::{KEY, STATE},
    now, verify_credential,
};
use anyhow::{Result, ensure};
use ph_signing::{Identity, User};
use serde_json::Value;
use std::path::PathBuf;

impl Config {
    pub fn profile_path(&self) -> PathBuf {
        self.data_dir.join("member.json")
    }
    pub fn profile(&self) -> Profile {
        Profile::at(self.profile_path())
    }
    pub fn wallet_path(&self) -> PathBuf {
        self.data_dir.join("wallet.json")
    }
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
    pub fn activate(&self, key: &AppKey, proof: &Value) -> Result<Claims> {
        ensure!(!self.memory, "sign-in requires a persistent profile");
        self.in_files()?;
        self.owns_account()?;
        self.check_binding(key, &verify_credential(proof, now())?)?;
        self.profile()
            .activate(proof, key.did(), now())
            .map_err(Into::into)
    }
    /// Remove the account of the file. The app key and its own account stay.
    pub fn deactivate(&self) -> Result<()> {
        self.in_files()?;
        self.owns_account()?;
        Ok(self.profile().deactivate()?)
    }
    pub fn delegate(&self, key: &AppKey, wallet: &Wallet, days: u32) -> Result<Value> {
        Ok(wallet.delegate(key.did(), &self.app_name, self.chain_id.into(), days)?)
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
    pub(super) fn session(
        &self,
        reactor: &Reactor,
        key: &AppKey,
        account: &Claims,
        session: &CancellationToken,
    ) -> Reactor {
        let cancel = session.clone();
        let identity = self.signing_identity(key, account);
        let expires = account.expires_at;
        let member = self.watches_account().then(|| self.profile_path());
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
    fn switch_account(&mut self, account: Claims) {
        self.session.cancel();
        self.session = CancellationToken::new();
        let reactor = self
            .config
            .session(self.reactor(), &self.key, &account, &self.session);
        self.client = Client::new(reactor);
        self.account = account;
    }
    pub fn sign_in(&mut self, proof: &Value) -> Result<()> {
        let account = self.config.activate(&self.key, proof)?;
        self.switch_account(account);
        Ok(())
    }
    /// End this app's use of the wallet. Server credentials, documents,
    /// the app key and versioned remote history are independent.
    pub fn sign_out(&mut self) -> Result<()> {
        if !self.config.memory {
            self.config.deactivate()?;
        }
        self.switch_account(self.config.local_account(&self.key));
        Ok(())
    }
    /// Sign in with this credential, or sign out without one, and open the
    /// documents in another folder. The new runtime has the same models,
    /// installed packages and settings, and this one only has to be closed.
    /// After an error, this one goes on with its account.
    pub async fn switch(
        &mut self,
        proof: Option<&Value>,
        documents: Option<PathBuf>,
    ) -> Result<Runtime> {
        ensure!(!self.config.memory, "sign-in requires a persistent profile");
        let installed = self.store().get(STATE, KEY).await?.value;
        let before = self.config.profile().read()?;
        match proof {
            Some(proof) => drop(self.config.activate(&self.key, proof)?),
            None => self.config.deactivate()?,
        }
        let parts = &self.parts;
        let builder = Builder {
            config: Config {
                documents,
                ..parts.config.clone()
            },
            registry: parts.registry.clone(),
            loader: parts.loader.clone(),
            backend: None,
            reactor: parts.reactor.clone(),
            trust: parts.trust.clone(),
            wait: Default::default(),
            installed,
            trial: false,
        };
        let opened = builder.open().await;
        if opened.is_err() {
            self.take_back(before.as_ref())?;
        }
        opened
    }
    /// Go on with the account of this runtime after a [`Self::switch`] whose
    /// result nobody can use. `credential` is the one from before.
    pub fn take_back(&mut self, credential: Option<&Value>) -> Result<()> {
        self.config.profile().restore(credential)?;
        // The session ends with each change of the credential file.
        self.switch_account(self.account.clone());
        Ok(())
    }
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
impl Config {
    /// A token of the identity of this server. It also works while the server
    /// runs.
    pub async fn bearer(&self, lifetime: u64, audience: Option<&str>) -> Result<String> {
        let (key, account) = self.current_identity().await?;
        bearer(&key, &account, lifetime, audience)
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
