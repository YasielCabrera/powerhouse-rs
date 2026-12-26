//! The account in a file, and the sign-in while the runtime is open.
use crate::{
    AppKey, Builder, CancellationToken, Claims, Client, Config, Profile, Runtime, Wallet,
    account::bearer,
    management::{KEY, STATE},
    now, verify_credential,
};
use anyhow::{Context, Result, ensure};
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
    /// The file of the account, if a change of it must end the session.
    pub(crate) fn member(&self) -> Option<PathBuf> {
        self.watches_account().then(|| self.profile_path())
    }
    /// A token of the identity of this server. It also works while the server
    /// runs.
    pub async fn bearer(&self, lifetime: u64, audience: Option<&str>) -> Result<String> {
        let (key, account) = self.current_identity().await?;
        bearer(&key, &account, lifetime, audience)
    }
}

impl Runtime {
    fn switch_account(&mut self, account: Claims) {
        self.session.cancel();
        self.session = CancellationToken::new();
        let config = &self.config;
        let member = config.member();
        let reactor = config.session(self.reactor(), &self.key, &account, &self.session, member);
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
        let native = self.native.as_ref();
        let recipe = &native
            .context("this runtime was not opened from files")?
            .recipe;
        let installed = self.store().get(STATE, KEY).await?.value;
        let before = self.config.profile().read()?;
        match proof {
            Some(proof) => drop(self.config.activate(&self.key, proof)?),
            None => self.config.deactivate()?,
        }
        let builder = Builder {
            config: Config {
                documents,
                ..recipe.config.clone()
            },
            registry: recipe.registry.clone(),
            loader: recipe.loader.clone(),
            backend: None,
            reactor: recipe.reactor.clone(),
            trust: recipe.trust.clone(),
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
}
