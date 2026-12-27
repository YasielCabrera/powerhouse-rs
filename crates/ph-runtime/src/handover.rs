//! A new signing key for a server that runs, where the key is a secret of the
//! platform. The program cannot change such a secret, so it gets both keys
//! until the new one signs:
//!
//! 1. The operator adds the new key as a second secret.
//! 2. [`Handover`] gives the new key what only the current one can manage. The
//!    store then remembers which key signs.
//! 3. The next start uses the new key, see [`SigningKeys::choose`].
//! 4. The operator removes the earlier key.
use crate::{AppKey, Claims, Runtime};
use anyhow::{Context, Result, bail, ensure};
use ph_identity::Credentials;
use ph_policy::{Decision, Request, Subject};
use ph_sdk::{Client, DocumentKey, Grant, Principal};
use ph_store::{Commit, Store};
use ph_wire::Fault;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::sync::Arc;

const SPACE: &str = "runtime.signing-key";
const CHANGE: &str = "change";
/// The secret with the current key.
pub const KEY_ENV: &str = "PH_RENOWN_PRIVATE_KEY";
/// The secret with the next key.
pub const NEXT_KEY_ENV: &str = "PH_RENOWN_NEXT_PRIVATE_KEY";

/// The last change of the key.
#[derive(Clone, Debug, Serialize, Deserialize)]
struct Change {
    from: String,
    to: String,
    /// The start with the new key has revoked the earlier one.
    #[serde(default)]
    revoked: bool,
    /// The keys before `from`. A credential of one of them can still be there.
    #[serde(default)]
    earlier: Vec<String>,
}
async fn read(store: &dyn Store) -> Result<(u64, Option<Change>)> {
    let row = store.get(SPACE, CHANGE).await?;
    let change = row.value.map(serde_json::from_value).transpose()?;
    Ok((row.revision, change))
}
async fn write(store: &dyn Store, revision: u64, change: &Change) -> Result<()> {
    let mut commit = Commit::default();
    commit
        .guard(SPACE, CHANGE, revision)
        .put(SPACE, CHANGE, json!(change));
    store.commit(commit).await?;
    Ok(())
}

/// The keys that the platform gives to a server.
pub struct SigningKeys {
    /// This one signs.
    pub key: AppKey,
    pub other: Option<OtherKey>,
}
/// The key that does not sign, during a change.
#[derive(Clone)]
pub struct OtherKey {
    pub key: AppKey,
    /// It signed before the change. Otherwise it is the next one.
    pub earlier: bool,
}
impl SigningKeys {
    /// Which key signs for the server of this store. `current` and `next` are
    /// the values of [`KEY_ENV`] and [`NEXT_KEY_ENV`].
    pub async fn choose(
        store: &dyn Store,
        current: Option<AppKey>,
        next: Option<AppKey>,
    ) -> Result<Self> {
        let change = read(store).await?.1;
        if let Some(Change { from, to, .. }) = &change {
            if let Some(key) = next.as_ref().filter(|key| key.did() == to) {
                let earlier = current.filter(|key| key.did() == from);
                let other = earlier.map(|key| OtherKey { key, earlier: true });
                return Ok(Self {
                    key: key.clone(),
                    other,
                });
            }
            ensure!(
                current.as_ref().is_none_or(|key| key.did() != from),
                "the server signs with {to} since its signing key was changed. Store that key in {KEY_ENV}, or in {NEXT_KEY_ENV}"
            );
        }
        let (key, next) = match (current, next) {
            (Some(key), next) => (key, next),
            (None, Some(key)) => (key, None),
            (None, None) => bail!("set {KEY_ENV} to the signing key"),
        };
        let next = next.filter(|next| next.did() != key.did());
        Ok(Self {
            key,
            other: next.map(|key| OtherKey {
                key,
                earlier: false,
            }),
        })
    }
}

/// Whether this credential belongs to a key that signed before `key`.
pub(crate) async fn is_earlier(
    store: &dyn Store,
    key: &AppKey,
    credential: &Claims,
) -> Result<bool> {
    let change = read(store).await?.1;
    let owner = &credential.app_key;
    Ok(change.is_some_and(|change| {
        change.to == key.did()
            && change.to != *owner
            && (change.from == *owner || change.earlier.contains(owner))
    }))
}
/// Accept the earlier key no longer. An administrator can accept it again.
pub(crate) async fn revoke(
    store: &dyn Store,
    key: &AppKey,
    credentials: &Credentials,
) -> Result<()> {
    let (revision, change) = read(store).await?;
    let Some(mut change) = change.filter(|change| change.to == key.did() && !change.revoked) else {
        return Ok(());
    };
    let revoked = credentials
        .change(|credentials| credentials.invalidate_key(&change.from))
        .await?;
    tracing::warn!(
        previous = change.from,
        current = change.to,
        "the server signs with a new key, and accepts {revoked} credentials of the earlier one no longer. Revoke the earlier key on the other servers"
    );
    change.revoked = true;
    write(store, revision, &change).await
}

/// Whether the same change can work a little later.
fn passes(error: &anyhow::Error) -> bool {
    ph_reactor::is_outage(error) || Fault::REACTOR_BUSY.caused(error)
}
/// Gives the new key what only the earlier one can manage.
#[derive(Clone)]
pub struct Handover {
    /// Signs with the earlier key.
    client: Client,
    from: Account,
    to: Account,
}
#[derive(Clone)]
struct Account {
    key: String,
    address: String,
}
impl Account {
    fn of(claims: &Claims) -> Self {
        Self {
            key: claims.app_key.clone(),
            address: claims.address.clone(),
        }
    }
    /// Whether this account surely can change the permissions.
    fn manages(&self, auth: &Value) -> bool {
        let subject = Subject {
            key: Some(self.key.clone()),
            address: Some(self.address.clone()),
        };
        let request = Request::execute("auth", "SET_GRANT");
        ph_policy::evaluate(auth, &subject, request, None, None) == Decision::Allow
    }
}
/// One page of a [`Handover`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Moved {
    pub seen: usize,
    /// The documents that got a permission for the new key.
    pub documents: Vec<String>,
    /// The documents that refused it, and why. The new key cannot change them.
    pub refused: Vec<(String, String)>,
    /// Where the next page begins. None at the end.
    pub after: Option<String>,
}
impl Handover {
    pub fn new(runtime: &Runtime, other: &OtherKey) -> Self {
        let config = &runtime.config;
        let own = Account::of(&runtime.account);
        let (from, to, key, claims) = if other.earlier {
            let claims = config.local_account(&other.key);
            (Account::of(&claims), own, &other.key, claims)
        } else {
            // Its account begins as the one of a device.
            let to = Account::of(&config.local_account(&other.key));
            (own, to, &runtime.key, runtime.account.clone())
        };
        let identity = config.signing_identity(key, &claims);
        let author = runtime.reactor().with_author(identity, || Ok(()));
        Self {
            client: Client::new(author),
            from,
            to,
        }
    }
    pub fn from(&self) -> &str {
        &self.from.key
    }
    pub fn to(&self) -> &str {
        &self.to.key
    }
    fn store(&self) -> &Arc<dyn Store> {
        self.client.reactor().store()
    }
    /// Look at so many documents. A page can run twice.
    pub async fn page(&self, after: Option<&str>, rows: u32) -> Result<Moved> {
        let page = ph_reactor::permissions(self.store().as_ref(), after, rows).await?;
        let mut moved = Moved {
            seen: page.len(),
            after: page.last().map(|(row, _, _)| row.clone()),
            ..Moved::default()
        };
        for (_, key, auth) in page {
            let protected = auth["version"]
                .as_f64()
                .is_some_and(|version| version != 0.0);
            if !protected || !self.from.manages(&auth) || self.to.manages(&auth) {
                continue;
            }
            let id = key.document_id.clone();
            match self.grant(&key).await {
                Ok(()) => moved.documents.push(id),
                Err(error) if passes(&error) => {
                    return Err(error).with_context(|| format!("document {id}"));
                }
                // Such as one whose package is gone. It must not keep a key that
                // somebody else can have.
                Err(error) => moved.refused.push((id, format!("{error:#}"))),
            }
        }
        Ok(moved)
    }
    async fn grant(&self, document: &DocumentKey) -> Result<()> {
        let id = format!("signing-key-{}", &self.to.address[2..10]);
        let grant = Grant::execute(&id, Principal::Address(self.to.address.clone()), "*");
        let grant = grant.description("The new signing key of the server");
        self.client.sharing(document).set(grant).await?;
        Ok(())
    }
    /// From the next start on, the new key signs.
    pub async fn finish(&self) -> Result<()> {
        let store = self.store().as_ref();
        let (revision, change) = read(store).await?;
        let mut earlier = vec![];
        if let Some(change) = change {
            if change.from == self.from.key && change.to == self.to.key {
                return Ok(());
            }
            earlier = change.earlier;
            earlier.push(change.from);
        }
        let change = Change {
            from: self.from.key.clone(),
            to: self.to.key.clone(),
            revoked: false,
            earlier,
        };
        write(store, revision, &change).await
    }
}
