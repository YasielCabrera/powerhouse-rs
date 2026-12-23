//! Reversible single-collection cutover for applications that route all writes
//! through a shared journal. The journal can live on a separate SQLite or
//! PostgreSQL store. Remote synchronization remains the normal drive protocol.
mod checkpoint;
use anyhow::{Context, Result, bail, ensure};
pub use checkpoint::{Checkpoint, Entry, Scope, capture, compare};
use ph_remote::Client;
use ph_store::{Commit, Store};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::{collections::BTreeMap, sync::Arc};
use uuid::Uuid;

const ROUTES: &str = "cutover.routes";
const AUDIT: &str = "cutover.receipts";

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum Side {
    #[default]
    Primary,
    Candidate,
}
impl Side {
    pub fn opposite(self) -> Self {
        match self {
            Self::Primary => Self::Candidate,
            Self::Candidate => Self::Primary,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct Admission {
    pub id: String,
    pub route: Side,
    pub epoch: u64,
    pub request_digest: String,
    pub admitted_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct State {
    pub configuration: String,
    pub route: Side,
    pub epoch: u64,
    pub frozen: bool,
    pub pending: BTreeMap<String, Admission>,
    pub last: Option<Receipt>,
}

/// Supplemental evidence supplied by the host for data outside GraphQL.
/// A missing acknowledgment is represented by a nonzero pending count.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Drain {
    pub pending_jobs: u64,
    pub pending_messages: u64,
    pub held: u64,
    pub failed: u64,
    pub external_writers_fenced: bool,
    pub effects_paused: bool,
    pub checkpoint: String,
    pub attachment_inventory: String,
    pub authorization_evidence: String,
    pub purge_fences: String,
}
impl Drain {
    fn verify(&self) -> Result<()> {
        ensure!(
            self.external_writers_fenced && self.effects_paused,
            "external writers or effects active"
        );
        ensure!(
            self.pending_jobs == 0
                && self.pending_messages == 0
                && self.held == 0
                && self.failed == 0,
            "drain incomplete"
        );
        for value in [
            &self.checkpoint,
            &self.attachment_inventory,
            &self.authorization_evidence,
            &self.purge_fences,
        ] {
            ph_wire::validate_name(value)?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Evidence {
    pub primary: Drain,
    pub candidate: Drain,
    /// A recording of a successful shadow replay back to the old runtime.
    pub reverse_rehearsal: String,
}
impl Evidence {
    fn verify(&self) -> Result<()> {
        self.primary.verify()?;
        self.candidate.verify()?;
        ph_wire::validate_name(&self.reverse_rehearsal)?;
        ensure!(
            self.primary.attachment_inventory == self.candidate.attachment_inventory,
            "attachment inventory mismatch"
        );
        ensure!(
            self.primary.authorization_evidence == self.candidate.authorization_evidence,
            "authorization mismatch"
        );
        ensure!(
            self.primary.purge_fences == self.candidate.purge_fences,
            "purge fence mismatch"
        );
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct Receipt {
    pub epoch: u64,
    pub from: Side,
    pub to: Side,
    pub at: String,
    pub checkpoint: String,
    pub documents: usize,
    pub operations: usize,
    pub evidence: Evidence,
}

#[derive(Clone)]
pub struct Gate {
    journal: Arc<dyn Store>,
    scope: Scope,
    primary: Client,
    candidate: Client,
    configuration: String,
}

/// The addresses of both servers. They must differ.
pub fn endpoints<'a>(primary: &'a Client, candidate: &'a Client) -> Result<[&'a str; 2]> {
    let address = |client: &'a Client| {
        let transport = client.transport().context("a cutover needs two servers")?;
        anyhow::Ok(transport.endpoint())
    };
    let found = [address(primary)?, address(candidate)?];
    ensure!(found[0] != found[1], "identical cutover endpoints");
    Ok(found)
}

impl Gate {
    /// Both coordinators and writers must use the same durable journal. The
    /// endpoint pair and model set cannot be changed under an active pilot.
    pub async fn open(
        journal: Arc<dyn Store>,
        scope: Scope,
        primary: Client,
        candidate: Client,
    ) -> Result<Self> {
        scope.validate()?;
        let [left, right] = endpoints(&primary, &candidate)?;
        let configuration = ph_wire::digest(&json!([1, scope, left, right]))?;
        let gate = Self {
            journal,
            scope,
            primary,
            candidate,
            configuration,
        };
        gate.update(|_| Ok(())).await?;
        Ok(gate)
    }
    async fn read(&self) -> Result<(u64, State)> {
        let row = self.journal.get(ROUTES, &self.scope.drive).await?;
        let state: State = if let Some(value) = row.value {
            serde_json::from_value(value)?
        } else {
            ensure!(row.revision == 0, "missing cutover state");
            State {
                configuration: self.configuration.clone(),
                route: Side::Primary,
                epoch: 0,
                frozen: false,
                pending: BTreeMap::new(),
                last: None,
            }
        };
        ensure!(
            state.configuration == self.configuration,
            "pilot configuration mismatch"
        );
        Ok((row.revision, state))
    }
    fn change(&self, revision: u64, state: &State) -> Commit {
        let mut batch = Commit::default();
        batch.guard(ROUTES, &self.scope.drive, revision).put(
            ROUTES,
            &self.scope.drive,
            json!(state),
        );
        batch
    }
    async fn update<T>(&self, change: impl Fn(&mut State) -> Result<T>) -> Result<T> {
        for _ in 0..64 {
            let (revision, mut state) = self.read().await?;
            let value = change(&mut state)?;
            match self.journal.commit(self.change(revision, &state)).await {
                Ok(_) => return Ok(value),
                Err(e) if e.is_conflict() => tokio::task::yield_now().await,
                Err(e) => return Err(e.into()),
            }
        }
        bail!("pilot contention")
    }
    pub async fn state(&self) -> Result<State> {
        Ok(self.read().await?.1)
    }
    pub fn client(&self, side: Side) -> &Client {
        match side {
            Side::Primary => &self.primary,
            Side::Candidate => &self.candidate,
        }
    }
    /// Commit admission before sending the request. On a lost response leave
    /// the ticket pending until a receipt or signed operation proves its fate.
    pub async fn admit(&self, request_digest: &str) -> Result<Admission> {
        ph_wire::validate_name(request_digest)?;
        self.update(|state| {
            ensure!(!state.frozen, "WritesFrozen");
            ensure!(
                state.pending.len() < 1024,
                "too many unresolved pilot writes"
            );
            let value = Admission {
                id: Uuid::new_v4().to_string(),
                route: state.route,
                epoch: state.epoch,
                request_digest: request_digest.into(),
                admitted_at: ph_wire::timestamp(),
            };
            state.pending.insert(value.id.clone(), value.clone());
            Ok(value)
        })
        .await
    }
    pub async fn settle(&self, ticket: &Admission, receipt_digest: &str) -> Result<()> {
        ph_wire::validate_name(receipt_digest)?;
        let key = format!("{}/write/{}", self.scope.drive, ticket.id);
        for _ in 0..64 {
            let (revision, mut state) = self.read().await?;
            let evidence = json!({"admission":ticket,"receipt":receipt_digest});
            if !state.pending.contains_key(&ticket.id) {
                ensure!(
                    self.journal.get(AUDIT, &key).await?.value.as_ref() == Some(&evidence),
                    "unknown or conflicting write receipt"
                );
                return Ok(());
            }
            ensure!(
                state.pending.remove(&ticket.id).as_ref() == Some(ticket),
                "wrong write ticket"
            );
            let mut batch = self.change(revision, &state);
            batch.guard(AUDIT, &key, 0).put(AUDIT, &key, evidence);
            match self.journal.commit(batch).await {
                Ok(_) => return Ok(()),
                Err(e) if e.is_conflict() => tokio::task::yield_now().await,
                Err(e) => return Err(e.into()),
            }
        }
        bail!("pilot contention")
    }
    pub async fn freeze(&self, epoch: u64) -> Result<usize> {
        self.update(|s| {
            ensure!(s.epoch == epoch, "stale pilot epoch");
            s.frozen = true;
            Ok(s.pending.len())
        })
        .await
    }
    pub async fn compare(&self) -> Result<Checkpoint> {
        compare(&self.primary, &self.candidate, &self.scope).await
    }
    /// Transition in either direction. Failing any check, including an
    /// uncertain commit, requires inspecting the journal before proceeding.
    pub async fn switch(&self, epoch: u64, evidence: Evidence) -> Result<Receipt> {
        let (revision, mut state) = self.read().await?;
        ensure!(state.epoch == epoch, "stale pilot epoch");
        ensure!(state.frozen, "freeze the pilot first");
        ensure!(state.pending.is_empty(), "unresolved admitted writes");
        evidence.verify()?;
        let checkpoint = self.compare().await?;
        let next = epoch.checked_add(1).context("pilot epoch exhausted")?;
        let receipt = Receipt {
            epoch: next,
            from: state.route,
            to: state.route.opposite(),
            at: ph_wire::timestamp(),
            documents: checkpoint.documents.len(),
            operations: checkpoint.documents.iter().map(|d| d.operations).sum(),
            checkpoint: checkpoint.digest()?,
            evidence,
        };
        state.route = receipt.to;
        state.last = Some(receipt.clone());
        state.epoch = next;
        state.frozen = false;
        let mut batch = self.change(revision, &state);
        let key = format!("{}/switch/{next:020}", self.scope.drive);
        batch.guard(AUDIT, &key, 0).put(AUDIT, key, json!(receipt));
        self.journal.commit(batch).await?;
        Ok(receipt)
    }
}
