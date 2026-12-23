//! Store-free writes with optional caller signatures and durable receipts.
//! Transport identity is separate. Setting a signer never creates a bearer.
use super::*;
use anyhow::bail;
use ph_wire::Fault;
use ph_wire::{DOCUMENT, validate_name};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex, Weak},
    time::Duration,
};

type Gate = futures::lock::Mutex<()>;
type Chains = Arc<Mutex<BTreeMap<(String, String), Weak<Gate>>>>;

/// Sends edits to a server, with a signature if it has a signer.
#[derive(Clone)]
pub struct Writer {
    pub(crate) client: Client,
    pub(crate) signer: Option<Arc<Identity>>,
    pub(crate) models: Arc<ph_model::Registry>,
    timeout: Duration,
    chains: Chains,
}

/// How to upgrade a document.
#[derive(Clone, Copy, Debug)]
pub struct UpgradeOptions {
    /// How often to try again after another write came first.
    pub max_conflict_retries: u32,
}
impl Default for UpgradeOptions {
    fn default() -> Self {
        Self {
            max_conflict_retries: 3,
        }
    }
}

impl Client {
    /// A writer without a signer. It waits up to 30 seconds for a job.
    pub fn writer(&self) -> Writer {
        Writer {
            client: self.clone(),
            signer: None,
            models: Default::default(),
            timeout: Duration::from_secs(30),
            chains: Default::default(),
        }
    }
}

impl Writer {
    /// Sign the actions with this key.
    pub fn signed_by(mut self, signer: Identity) -> Self {
        self.signer = Some(Arc::new(signer));
        self
    }
    /// How long to wait for a job.
    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }
    /// Signed, multi-action pushes need the exact version to calculate
    /// each intermediate scope state before sending the request.
    pub fn with_models(mut self, models: ph_model::Registry) -> Self {
        self.models = Arc::new(models);
        self
    }
    /// The client behind this writer.
    pub fn client(&self) -> &Client {
        &self.client
    }
    /// The same signer, models and order of undo, for another connection.
    pub fn on(&self, client: Client) -> Self {
        Self {
            client,
            ..self.clone()
        }
    }
    /// Whether the writer has a signer.
    pub fn is_signed(&self) -> bool {
        self.signer.is_some()
    }

    /// A server can supply policy and protocols, never an executable model.
    pub async fn new_document(
        &self,
        model: &ph_model::Model,
        options: Creation,
        parent: Option<&str>,
    ) -> Result<Value> {
        let mut defaults = self
            .client
            .create_defaults(Some(model.id()), parent)
            .await?;
        // The GraphQL defaults advertise the signature version independently.
        defaults
            .protocol_versions
            .entry("signature".into())
            .or_insert(2);
        ensure!(
            json!(defaults.protocol_versions) == ph_wire::protocols()
                && defaults.signature_policy == "v2-required",
            "unsupported server creation defaults"
        );
        let jwk = self
            .signer
            .as_ref()
            .map(|s| s.public_jwk())
            .unwrap_or_else(|| json!({}));
        options.draft(model, jwk)
    }

    pub(crate) async fn resolve(&self, key: &DocumentKey) -> Result<(DocumentKey, Document)> {
        let doc = self.client.get(key).await?;
        ensure!(
            doc.id == key.document_id || doc.slug.as_deref() == Some(&key.document_id),
            "document does not match requested ID or slug"
        );
        let key = DocumentKey::new(&doc.id, &key.branch);
        key.validate()?;
        Ok((key, doc))
    }
    pub(crate) fn sign(
        &self,
        key: &DocumentKey,
        actions: &mut [Action],
        doc: Option<&Document>,
    ) -> Result<()> {
        let Some(signer) = &self.signer else {
            return Ok(());
        };
        for a in actions {
            a.validate()?;
            if a.signer_key().is_some() {
                continue;
            }
            ensure!(
                a.context.as_ref().is_none_or(|v| v.get("signer").is_none()),
                "malformed signer"
            );
            let target = a.write_key(key);
            target.validate()?;
            let previous = match doc.filter(|d| d.id == target.document_id) {
                Some(d) => super::prediction::scope_hash(d, &a.scope)?,
                None => String::new(),
            };
            signer.sign_for(&target.document_id, &target.branch, a, &previous)?;
        }
        Ok(())
    }

    fn handle(&self, key: DocumentKey, accepted: Job) -> Result<WriteHandle> {
        ensure!(
            key.document_id == accepted.document_id && !accepted.id.is_empty(),
            "unexpected write receipt"
        );
        Ok(WriteHandle {
            client: self.client.clone(),
            timeout: self.timeout,
            key,
            accepted,
        })
    }

    /// Send actions to a document as one job.
    pub async fn submit(&self, key: &DocumentKey, mut actions: Vec<Action>) -> Result<WriteHandle> {
        let (key, doc) = self.resolve(key).await?;
        ensure!(
            actions.iter().all(|a| a.write_key(&key) == key),
            "use a creation batch for a second write target"
        );
        ensure!(!actions.is_empty(), "empty action batch");
        if self.signer.is_some() && actions.len() > 1 {
            self.predict(&key, &mut actions, doc)?;
        } else {
            self.sign(&key, &mut actions, Some(&doc))?;
        }
        let accepted = self.client.submit(&key, &actions).await?;
        self.handle(key, accepted)
    }
    /// Send actions and read the document after them.
    pub async fn execute(&self, key: &DocumentKey, actions: Vec<Action>) -> Result<Document> {
        self.submit(key, actions).await?.document().await
    }
    /// Send one action and read the document after it.
    pub async fn apply(&self, key: &DocumentKey, action: Action) -> Result<Document> {
        self.execute(key, vec![action]).await
    }

    /// Signs action targets independently. A create may write a relationship
    /// on its parent. Existing signatures are kept intact for verification.
    pub async fn batch(&self, mut plans: Vec<Plan>) -> Result<BTreeMap<String, WriteHandle>> {
        ensure!(!plans.is_empty(), "empty batch");
        let mut created = BTreeSet::new();
        let mut keys = BTreeMap::new();
        for plan in &mut plans {
            validate_name(&plan.key)?;
            ensure!(!plan.actions.is_empty(), "empty batch job");
            ensure!(
                plan.actions.iter().all(|a| a.scope == plan.scope),
                "mixed batch scopes"
            );
            let mut key = DocumentKey::new(&plan.document_id_or_slug, &plan.branch);
            key.validate()?;
            let creating = plan
                .actions
                .first()
                .is_some_and(|a| a.kind == "CREATE_DOCUMENT");
            if creating {
                ph_wire::check_genesis(&key, &plan.actions[0])?;
                created.insert(key.storage_key());
            } else if !created.contains(&key.storage_key()) {
                key = self.resolve(&key).await?.0;
                plan.document_id_or_slug.clone_from(&key.document_id);
            }
            for a in &plan.actions {
                let target = a.write_key(&key);
                ensure!(
                    target == key
                        || (creating
                            && a.kind == "ADD_RELATIONSHIP"
                            && a.input["targetId"] == key.document_id),
                    "unexpected target in batch"
                );
            }
            self.sign(&key, &mut plan.actions, None)?;
            ensure!(
                keys.insert(plan.key.clone(), key).is_none(),
                "duplicate batch key"
            );
        }
        let mut result = BTreeMap::new();
        for item in self.client.batch(&plans).await? {
            let key = keys
                .remove(&item.key)
                .context("unknown or duplicate result key")?;
            result.insert(item.key, self.handle(key, item.job)?);
        }
        ensure!(keys.is_empty(), "missing batch receipt");
        Ok(result)
    }

    /// Rename a document.
    pub async fn rename(&self, key: &DocumentKey, name: &str) -> Result<Document> {
        self.apply(key, Action::new("SET_NAME", json!({"name":name})))
            .await
    }
    /// Change the slug.
    pub async fn slug(&self, key: &DocumentKey, slug: &str) -> Result<Document> {
        self.apply(key, Action::new("SET_SLUG", json!({"slug":slug})))
            .await
    }
    /// Choose the editor that opens the document.
    pub async fn editor(&self, key: &DocumentKey, editor: Option<&str>) -> Result<Document> {
        self.apply(
            key,
            Action::new("SET_PREFERRED_EDITOR", json!({"preferredEditor":editor})),
        )
        .await
    }

    /// Undo the last edit of a scope that can be undone.
    pub async fn undo(&self, key: &DocumentKey, scope: &str) -> Result<Document> {
        self.retract(key, scope, false).await
    }
    /// Apply the last undone edit of a scope again.
    pub async fn redo(&self, key: &DocumentKey, scope: &str) -> Result<Document> {
        self.retract(key, scope, true).await
    }
    async fn retract(&self, key: &DocumentKey, scope: &str, redo: bool) -> Result<Document> {
        let (key, doc) = self.resolve(key).await?;
        ensure!(
            doc.protocol_versions["base-reducer"] == 3,
            "unsupported retraction protocol"
        );
        let gate = {
            let mut chains = self
                .chains
                .lock()
                .map_err(|_| anyhow::anyhow!("undo lock unavailable"))?;
            chains.retain(|_, weak| weak.strong_count() > 0);
            let slot = chains
                .entry((key.storage_key(), scope.to_owned()))
                .or_default();
            if let Some(gate) = slot.upgrade() {
                gate
            } else {
                let gate = Arc::new(Gate::new(()));
                *slot = Arc::downgrade(&gate);
                gate
            }
        };
        let _guard = gate.lock().await;
        let targets = self.client.targets(&key, scope).await?;
        let target = if redo {
            targets.redo_target
        } else {
            targets.undo_target
        }
        .context("no applicable undo or redo target")?;
        self.apply(
            &key,
            Action::scoped(scope, "RETRACT", json!({"target":target})),
        )
        .await
    }

    /// Use the canonical server ID and revision vector for each attempt.
    /// Only a conclusive version-precondition failure permits another write.
    pub async fn upgrade(
        &self,
        key: &DocumentKey,
        to: u32,
        options: UpgradeOptions,
    ) -> Result<Document> {
        let mut key = key.clone();
        let mut retries = options.max_conflict_retries;
        loop {
            let (resolved, doc) = self.resolve(&key).await?;
            key = resolved;
            let current = doc.state[DOCUMENT]["version"]
                .as_u64()
                .context("missing document version")?;
            if current == u64::from(to) {
                return Ok(doc);
            }
            if current > u64::from(to) {
                bail!(Fault::DOWNGRADE_NOT_SUPPORTED)
            }
            let revisions: BTreeMap<_, _> = doc
                .revisions_list
                .iter()
                .map(|r| (&r.scope, r.revision))
                .collect();
            ensure!(
                revisions.len() == doc.revisions_list.len(),
                "duplicate scope revision"
            );
            let mut action = Action::scoped(
                DOCUMENT,
                "UPGRADE_DOCUMENT",
                json!({
                    "documentId":key.document_id,"model":doc.document_type,
                    "fromVersion":current,"toVersion":to,"revision":revisions
                }),
            );
            self.sign(&key, std::slice::from_mut(&mut action), Some(&doc))?;
            let accepted = self.client.submit(&key, &[action]).await?;
            let handle = self.handle(key.clone(), accepted)?;
            let job = handle.readable().await?;
            if job.status == "FAILED"
                && job.error_name.as_deref() == Some("UpgradePreconditionFailedError")
                && retries > 0
            {
                retries -= 1;
                continue;
            }
            job.ensure_applied()?;
            return Ok(self
                .client
                .read(&key, None, Some(&job.consistency_token))
                .await?
                .document);
        }
    }
}

impl Writer {
    /// Store a previously edited draft. A signed create uses a single
    /// document-scope batch job for the child genesis and parent link.
    pub async fn create(&self, draft: &Value, parent: Option<&str>) -> Result<Document> {
        if self.signer.is_none() {
            return self.client.create(draft, parent).await;
        }
        let mut edge = None;
        if let Some(id) = parent {
            let (_, doc) = self.resolve(&DocumentKey::main(id)).await?;
            if matches!(
                doc.document_type.as_str(),
                drive::DRIVE | drive::document_drive::ID
            ) {
                return self.drive(&doc.id).add_draft(draft, None).await;
            }
            let child = draft["header"]["id"].as_str().context("missing ID")?;
            edge = Some(
                Relationship::new(&DocumentKey::main(&doc.id), child, "child")
                    .action("ADD_RELATIONSHIP"),
            );
        }
        self.create_linked(draft, edge).await?.document().await
    }

    pub(crate) async fn create_linked(
        &self,
        draft: &Value,
        edge: Option<Action>,
    ) -> Result<WriteHandle> {
        let signer = self
            .signer
            .as_ref()
            .context("caller signature required for a linked create")?;
        let ph_history::Created { key, mut actions } = ph_history::Created::from_draft(draft)?;
        ensure!(
            draft["header"]["sig"]["publicKey"] == signer.public_jwk(),
            "draft creator does not match signer"
        );
        if let Some(edge) = edge {
            ensure!(
                key.branch == "main" && edge.write_key(&key) != key,
                "invalid creation parent"
            );
            actions.push(edge);
        }
        let plan = Plan {
            key: "create".into(),
            document_id_or_slug: key.document_id,
            branch: key.branch,
            scope: DOCUMENT.into(),
            actions,
            depends_on: vec![],
        };
        self.batch(vec![plan])
            .await?
            .remove("create")
            .context("missing creation receipt")
    }
}
