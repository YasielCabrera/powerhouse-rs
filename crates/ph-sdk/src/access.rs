//! Document permissions travel with the signed history. A Switchboard can
//! impose additional restrictions and is always responsible for authenticating
//! requests. Granting access here does not change that host policy.

use crate::{AUTH, Action, Client, Creation, Document, DocumentKey, GLOBAL, Job, WriteHandle};
use anyhow::{Context, Result, ensure};
use ph_policy::{GROUP_DOCUMENT_TYPE, validate_grant, validate_initial_grants};
use ph_wire::Fault;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::BTreeSet;

/// A principal is a single account, app key, group, predicate or everyone.
#[derive(Clone, Debug, PartialEq)]
pub enum Principal {
    /// An account, by its address.
    Address(String),
    /// An app key, as a `did:key`.
    Key(String),
    /// The members of a group document, by its ID.
    Group(String),
    /// Every caller for whom the condition is true.
    Match(Value),
    /// Every caller, also without a sign-in.
    Anyone,
}
impl Principal {
    fn value(self) -> Value {
        match self {
            Self::Address(a) => json!({"address":a}),
            Self::Key(k) => json!({"match":{"eq":[{"attr":"subject.key"},{"lit":k}]}}),
            Self::Group(g) => json!({"group":g}),
            Self::Match(m) => json!({"match":m}),
            Self::Anyone => json!({"anyone":true}),
        }
    }
}

/// A grant is validated against the document type on submission. Treat the
/// order as significant. Later matching grants take precedence.
#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(transparent)]
pub struct Grant(Value);

impl<'de> Deserialize<'de> for Grant {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let grant = Self(Value::deserialize(deserializer)?);
        grant.validate("").map_err(serde::de::Error::custom)?;
        Ok(grant)
    }
}

impl Grant {
    fn allow(id: &str, principal: Principal, scope: &str, can: &str) -> Self {
        Self(json!({
            "id":id,"description":id,"effect":"allow","principal":principal.value(),
            "capability":{"can":can,"scope":scope}
        }))
    }
    /// Let a principal read a scope.
    pub fn read(id: &str, principal: Principal, scope: &str) -> Self {
        Self::allow(id, principal, scope, "read")
    }
    /// An allowed execution also permits reads of the selected scope.
    /// Use `global` for a content editor. `*` grants administrative access.
    pub fn execute(id: &str, principal: Principal, scope: &str) -> Self {
        Self::allow(id, principal, scope, "execute")
    }
    /// Replace the description, which is the ID at first.
    pub fn description(mut self, description: &str) -> Self {
        self.0["description"] = description.into();
        self
    }
    /// Limit the grant to these operations.
    pub fn operations(mut self, operations: &[&str]) -> Self {
        self.0["capability"]["operation"] = json!(operations);
        self
    }
    /// Refuse what the grant describes, instead of allowing it.
    pub fn deny(mut self) -> Self {
        self.0["effect"] = "deny".into();
        self
    }
    /// Apply the grant only when the condition is true.
    pub fn when(mut self, condition: Value) -> Self {
        self.0["where"] = condition;
        self
    }
    /// The grant as JSON.
    pub fn value(&self) -> &Value {
        &self.0
    }
    /// Check the grant for a document type. An empty type skips the check of
    /// the operations.
    pub fn validate(&self, model: &str) -> Result<()> {
        validate_grant(&self.0, model)?;
        Ok(())
    }
    /// The standard auth action can also be submitted through a remote client.
    pub fn action(&self) -> Result<Action> {
        self.validate("")?;
        Ok(Action::scoped(AUTH, "SET_GRANT", json!({"grant":self})))
    }
}

fn policy(model: &str, creator: &str, grants: Vec<Grant>) -> Result<Value> {
    let grants = grants.into_iter().map(|g| g.0).collect::<Vec<_>>();
    validate_initial_grants(&grants, model, Some(creator))?;
    let mut ids = BTreeSet::new();
    ensure!(
        grants.iter().all(|g| ids.insert(g["id"].as_str())),
        "duplicate grant id"
    );
    Ok(json!({"version":1,"grants":grants}))
}

impl Client {
    /// The permissions of a document.
    pub fn sharing(&self, key: &DocumentKey) -> Sharing {
        Sharing {
            client: self.clone(),
            key: key.clone(),
        }
    }

    /// Bind this grant to the key that actually signs local writes. The
    /// declared account address is not proof of wallet ownership on a peer.
    pub fn owner_grant(&self) -> Grant {
        Grant::execute(
            "owner",
            Principal::Key(self.reactor().identity().did().into()),
            "*",
        )
        .description("Creating app")
    }

    /// Initialization additionally requires the key from the creation record.
    pub fn can_protect(&self, document: &Document) -> bool {
        self.reactor().config().replay.auth_enforcement
            && self.reactor().config().replay.auth_conditions
            && document.state[AUTH]["version"] == 0
            && ph_policy::is_document_creator(
                &document.header.sig["publicKey"],
                self.reactor().identity().did(),
            )
    }

    fn check_policy_features(&self, grant: &Value) -> Result<()> {
        let flags = self.reactor().config().replay;
        ensure!(flags.auth_enforcement, "document authorization is disabled");
        ensure!(
            flags.auth_groups || grant["principal"].get("group").is_none(),
            "group authorization is disabled"
        );
        ensure!(
            flags.auth_conditions
                || (grant["principal"].get("match").is_none() && grant.get("where").is_none()),
            "conditional authorization is disabled"
        );
        Ok(())
    }

    /// Create a document that only this app key can use at first.
    pub async fn create_protected(&self, model: &str, options: Creation) -> Result<WriteHandle> {
        self.create_protected_at(model, None, options).await
    }
    /// As [`Self::create_protected`], with a version of the model.
    pub async fn create_protected_at(
        &self,
        model: &str,
        version: Option<u32>,
        options: Creation,
    ) -> Result<WriteHandle> {
        self.create_with_policy(model, version, options, vec![self.owner_grant()])
            .await
    }

    /// Attach the authorization policy to the signed genesis upgrade. No
    /// unprotected document is committed or published first. Omitted scopes
    /// use the installed model's defaults. Supplying explicit scope data
    /// requires every recipient to be allowed to read those scopes to sync.
    pub async fn create_with_policy(
        &self,
        model: &str,
        version: Option<u32>,
        options: Creation,
        grants: Vec<Grant>,
    ) -> Result<WriteHandle> {
        let registry = self.reactor().registry();
        let descriptor = match version {
            Some(v) => registry.get(model, v),
            None => registry.latest(model),
        }
        .with_context(|| Fault::MODEL_UNAVAILABLE.because(model))?;
        let options = self.protected_options(descriptor, options, grants)?;
        self.create_at(model, Some(descriptor.version()), options)
            .await
    }
    pub(crate) fn protected_options(
        &self,
        descriptor: &ph_model::Model,
        mut options: Creation,
        grants: Vec<Grant>,
    ) -> Result<Creation> {
        let model = descriptor.id();
        ensure!(
            self.reactor().config().replay.auth_enforcement,
            "document authorization is disabled"
        );
        for grant in &grants {
            self.check_policy_features(grant.value())?;
        }
        let did = self.reactor().identity().did();
        let mut auth = policy(model, did, grants)?;
        auth["creator"] = did.into();
        let mut state = Creation::shared_snapshot(descriptor);
        if let Some(input) = options.initial_state.take() {
            state
                .as_object_mut()
                .context("invalid default state")?
                .extend(input.as_object().context("invalid initial state")?.clone());
        }
        ensure!(
            state.is_object()
                && state
                    .get(AUTH)
                    .is_none_or(|a| a == &ph_policy::default_auth()),
            "existing auth policy or invalid initial state"
        );
        state[AUTH] = auth;
        options.initial_state = Some(state);
        Ok(options)
    }

    /// The members of a group document.
    pub fn roster(&self, key: &DocumentKey) -> Roster {
        Roster {
            client: self.clone(),
            key: key.clone(),
        }
    }
}

/// Wait for the applied receipt rather than rereading content after an
/// operation that may have revoked the caller's last read grant.
#[derive(Clone)]
pub struct Sharing {
    client: Client,
    key: DocumentKey,
}

impl Sharing {
    /// The current permissions as JSON.
    pub async fn policy(&self) -> Result<Value> {
        Ok(self.client.read().require(&self.key).await?.state[AUTH].clone())
    }
    async fn submit(&self, action: Action) -> Result<Job> {
        let view = self.client.read();
        let decision = view
            .evaluate(&self.key, AUTH, &action.kind, Some(&action.input))
            .await?;
        ensure!(
            decision.allowed(),
            Fault::ACTION_DENIED.because(decision.denied_reason().unwrap_or_default())
        );
        let job = self
            .client
            .execute(&self.key, vec![action])
            .await?
            .readable()
            .await?;
        job.ensure_applied()?;
        Ok(job)
    }
    /// An open document can be initialized exactly once, by its creator.
    pub async fn initialize(&self, grants: Vec<Grant>) -> Result<Job> {
        let doc = self.client.read().require(&self.key).await?;
        ensure!(
            doc.state[AUTH]["version"] == 0,
            "auth policy is already initialized"
        );
        let did = self.client.reactor().identity().did();
        ensure!(
            ph_policy::is_document_creator(&doc.header.sig["publicKey"], did),
            "only the creator can initialize auth"
        );
        for g in &grants {
            self.client.check_policy_features(g.value())?;
        }
        let auth = policy(&doc.header.document_type, did, grants)?;
        self.submit(Action::scoped(AUTH, "INITIALIZE_AUTH", auth))
            .await
    }
    /// Protect an open document, with a grant for this app key alone.
    pub async fn protect(&self) -> Result<Job> {
        self.initialize(vec![self.client.owner_grant()]).await
    }
    /// Add a grant, or replace the one with the same ID.
    pub async fn set(&self, grant: Grant) -> Result<Job> {
        self.client.check_policy_features(grant.value())?;
        if let Some(doc) = self.client.read().get(&self.key).await? {
            ensure!(
                doc.state[AUTH]["version"] == 1,
                "initialize the policy first"
            );
            grant.validate(&doc.header.document_type)?;
        }
        self.submit(grant.action()?).await
    }
    /// Move a grant to another position. A later grant wins.
    pub async fn move_to(&self, id: &str, index: u32) -> Result<Job> {
        self.submit(Action::scoped(
            AUTH,
            "MOVE_GRANT",
            json!({"id":id,"index":index}),
        ))
        .await
    }
    /// Remove a grant.
    pub async fn remove(&self, id: &str) -> Result<Job> {
        self.submit(Action::scoped(AUTH, "REMOVE_GRANT", json!({"id":id})))
            .await
    }
}

/// The members of a group document. Grants can name the group.
#[derive(Clone)]
pub struct Roster {
    client: Client,
    key: DocumentKey,
}
impl Roster {
    async fn document(&self) -> Result<Document> {
        let doc = self.client.read().require(&self.key).await?;
        ensure!(
            doc.header.document_type == GROUP_DOCUMENT_TYPE && doc.header.branch == "main",
            "expected a Reactor group on main"
        );
        Ok(doc)
    }
    /// The addresses of the members.
    pub async fn members(&self) -> Result<Vec<String>> {
        let doc = self.document().await?;
        Ok(serde_json::from_value(
            doc.state[GLOBAL]
                .get("members")
                .context("roster is unavailable")?
                .clone(),
        )?)
    }
    async fn change(&self, operation: &str, address: &str) -> Result<Document> {
        ensure!(
            !address.trim().is_empty() && address == address.trim(),
            "expected an account address"
        );
        let key = self.document().await?.key();
        self.client
            .apply(&key, Action::new(operation, json!({"address":address})))
            .await
    }
    /// Add an account. The group refuses one that it has already.
    pub async fn add(&self, address: &str) -> Result<Document> {
        self.change("ADD_MEMBER", address).await
    }
    /// Remove an account. The group refuses one that it does not have.
    pub async fn remove(&self, address: &str) -> Result<Document> {
        self.change("REMOVE_MEMBER", address).await
    }
}
