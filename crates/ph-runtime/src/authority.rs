//! Host configuration for live and historical Renown checks.
use anyhow::Result;
use ph_identity::{Authority, Claims, IdentityError, IssuedCredentials, RenownClient};
use ph_sdk::{Action, reactor::SignerTrust};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::time::Duration;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Renown {
    /// The kind of service: its REST interface, or the graph of a Switchboard.
    pub source: Source,
    /// The address of the service.
    pub url: String,
    /// How long an answer counts before the server asks again.
    #[serde(default = "default_ttl")]
    pub cache_ttl_ms: u64,
    /// The most answers to keep. The oldest one that nobody uses goes first.
    /// Must be above the number of accounts that are connected at once, each
    /// counted once per app, because the server refuses further ones.
    #[serde(default = "default_entries")]
    pub cache_entries: usize,
}
fn default_ttl() -> u64 {
    60_000
}
fn default_entries() -> usize {
    Authority::DEFAULT_ENTRIES
}
#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Source {
    Rest,
    Switchboard,
}
impl Renown {
    pub fn new(source: Source, url: impl Into<String>) -> Self {
        Self {
            source,
            url: url.into(),
            cache_ttl_ms: default_ttl(),
            cache_entries: default_entries(),
        }
    }
    pub fn authority(&self) -> Result<Authority> {
        let client = match self.source {
            Source::Rest => RenownClient::rest(&self.url)?,
            Source::Switchboard => RenownClient::switchboard(&self.url)?,
        };
        let ttl = Duration::from_millis(self.cache_ttl_ms);
        Ok(Authority::bounded(client, ttl, self.cache_entries))
    }
}
pub(super) struct Trust {
    /// This server. Its own key needs no proof, also when its edits come back
    /// from a peer.
    pub own: Claims,
    pub local: Option<ph_identity::Credentials>,
    pub historical: IssuedCredentials,
    pub remote: Option<Authority>,
    pub strict: bool,
    /// Whether the permissions in a document decide about its edits.
    pub enforced: bool,
}
type Proof = Result<Claims, IdentityError>;
impl Trust {
    /// What this server knows about a signer, or `None` if it has to ask.
    fn proof(&self, action: &Value) -> Option<Proof> {
        let signer = match Claims::ordinary(action) {
            Ok(signer) => signer,
            Err(error) => return Some(Err(error)),
        };
        if signer.same_binding(&self.own) {
            return Some(Ok(self.own.clone()));
        }
        match self.historical.authorize_action(action) {
            Ok(proof) => Some(Ok(proof)),
            Err(_) if let Some(directory) = &self.local => Some(directory.issued_action(action)),
            Err(_) if signer.is_device() => Some(Err(IdentityError::NotAdmitted)),
            Err(error) => match &self.remote {
                Some(remote) => remote.known_issued(&signer).map(Ok),
                None => Some(Err(error)),
            },
        }
    }
    fn account(&self, proof: Proof) -> Result<Option<String>> {
        match proof {
            Ok(c) => Ok(Some(c.address)),
            Err(error) if self.strict => Err(error.into()),
            // A service that is away did not say that the key has no account.
            // Nobody asks again for a stored edit, so its grant would never count.
            Err(IdentityError::Unavailable) if self.enforced => {
                Err(IdentityError::Unavailable.into())
            }
            Err(_) => Ok(None),
        }
    }
}
#[async_trait::async_trait]
impl SignerTrust for Trust {
    async fn authorize(&self, action: &Action) -> Result<Option<String>> {
        let action = serde_json::to_value(action)?;
        let proof = match (self.proof(&action), &self.remote) {
            (None, Some(remote)) => remote.issued(&action).await,
            (known, _) => known.unwrap_or(Err(IdentityError::NotAdmitted)),
        };
        self.account(proof)
    }
    fn known(&self, action: &Action) -> Option<Result<Option<String>>> {
        let action = serde_json::to_value(action).ok()?;
        self.proof(&action).map(|proof| self.account(proof))
    }
}

#[cfg(all(test, feature = "native"))]
mod tests {
    use super::*;
    use ph_identity::{AppKey, Wallet};
    use ph_signing::{Identity, User};
    use serde_json::json;
    use std::{
        io::{BufRead, BufReader, Write},
        net::TcpListener,
        sync::{Arc, Mutex},
    };

    /// What the service says about each key. `None` while it is away.
    type Answer = Arc<Mutex<Option<Value>>>;

    fn serve(answer: Answer) -> Result<Renown> {
        let listener = TcpListener::bind(("127.0.0.1", 0))?;
        let url = format!("http://{}", listener.local_addr()?);
        std::thread::spawn(move || {
            for socket in listener.incoming() {
                let Ok(mut socket) = socket else { continue };
                let mut lines = BufReader::new(&socket).lines();
                while lines
                    .next()
                    .is_some_and(|line| line.is_ok_and(|line| !line.is_empty()))
                {}
                let Some(credential) = answer.lock().unwrap().clone() else {
                    continue;
                };
                let body = json!({ "credential": credential }).to_string();
                let size = body.len();
                let _ = write!(
                    socket,
                    "HTTP/1.1 200 OK\r\nContent-Length: {size}\r\nConnection: close\r\n\r\n{body}"
                );
            }
        });
        Ok(Renown::new(Source::Rest, url))
    }
    fn edit(key: &AppKey, address: &str) -> Result<Action> {
        let user = User {
            address: address.into(),
            network_id: "eip155".into(),
            chain_id: 1,
        };
        let mut action = Action::new("SET_GOAL", json!({"goal":"a"}));
        Identity::from_key(key.signing_key(), "test", user).sign_for(
            "a",
            "main",
            &mut action,
            "",
        )?;
        Ok(action)
    }

    #[tokio::test]
    async fn an_edit_waits_for_a_service_that_is_away() -> Result<()> {
        let folder = tempfile::tempdir()?;
        let wallet = Wallet::create(folder.path().join("wallet.json"), "password")?;
        let key = AppKey::generate();
        let answer = Answer::default();
        let service = serve(answer.clone())?;
        let server = AppKey::generate();
        let own = Claims {
            address: "0x00000000000000000000000000000000000000aa".into(),
            chain_id: 1,
            network_id: "eip155".into(),
            app_key: server.did().into(),
            expires_at: None,
        };
        let trust = |strict, enforced| {
            anyhow::Ok(Trust {
                own: own.clone(),
                local: None,
                historical: Default::default(),
                remote: Some(service.authority()?),
                strict,
                enforced,
            })
        };
        let (open, strict, off) = (
            trust(false, true)?,
            trust(true, true)?,
            trust(false, false)?,
        );
        let named = edit(&key, &wallet.address())?;
        let unnamed = edit(&key, "")?;

        for waits in [&open, &strict] {
            let error = waits.authorize(&named).await.unwrap_err();
            let error = error.downcast_ref();
            assert!(matches!(error, Some(IdentityError::Unavailable)));
        }
        assert!(open.known(&named).is_none());
        // Without permissions nobody needs the account.
        assert_eq!(off.authorize(&named).await?, None);
        // An edit that names no account has nothing to wait for.
        assert_eq!(open.authorize(&unnamed).await?, None);
        assert!(strict.authorize(&unnamed).await.is_err());

        // Nor has a key that signs without an account.
        let device = edit(&key, &ph_identity::device_address(key.did()))?;
        assert_eq!(open.authorize(&device).await?, None);
        assert!(matches!(open.known(&device), Some(Ok(None))));
        let error = strict.authorize(&device).await.unwrap_err();
        let error = error.downcast_ref();
        assert!(matches!(error, Some(IdentityError::NotAdmitted)));
        // The server knows itself, but not another account of its key.
        let mine = edit(&server, &own.address)?;
        for trust in [&open, &strict, &off] {
            assert_eq!(trust.authorize(&mine).await?.as_ref(), Some(&own.address));
        }
        let other = edit(&server, &wallet.address())?;
        assert!(open.authorize(&other).await.is_err());

        // The service knows no credential of the key.
        *answer.lock().unwrap() = Some(Value::Null);
        assert_eq!(open.authorize(&named).await?, None);
        assert!(strict.authorize(&named).await.is_err());

        let credential = wallet.delegate(key.did(), "test", 1, 1)?;
        *answer.lock().unwrap() = Some(credential);
        for trust in [&open, &strict, &off] {
            let account = trust.authorize(&named).await?;
            assert!(account.is_some_and(|a| a.eq_ignore_ascii_case(&wallet.address())));
            assert!(matches!(trust.known(&named), Some(Ok(Some(_)))));
        }
        Ok(())
    }
}
