use super::{Kind, Step, Work, read};
use anyhow::{Context, Result};
use ph_rt::{async_trait, duty::Budget, time::Duration};
use ph_runtime::Runtime;
use ph_sdk::{
    Reactor,
    reactor::{Check as Found, Checking, Compacting, Compaction, Rebuilding},
};
use ph_secrets::Vault;
use ph_store::Reclaim;
use ph_sync::SyncManager;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

/// A step ends after this time, so that the record is never far behind.
const TIME: Duration = Duration::from_secs(1);

/// Whether a step did enough. A Worker has no clock, but it counts.
fn enough(budget: &Budget, began: ph_rt::time::Instant) -> bool {
    budget.spent() || began.elapsed() > TIME
}

/// Compares all documents with a replay of their operations.
pub struct Check {
    pub reactor: Reactor,
    pub facts: Facts,
    /// The most entries of each list in the report.
    pub most: usize,
}
impl Check {
    /// A row of the store has a limit.
    pub const ONLINE: usize = 500;
}
#[async_trait]
impl Kind for Check {
    fn name(&self) -> &'static str {
        "check"
    }
    async fn step(&self, work: &mut Work, budget: &Budget) -> Result<Step> {
        let began = ph_rt::time::Instant::now();
        let mut place: Checking = read(&work.place)?;
        let mut found: Found = read(&work.report["check"])?;
        while !place.is_done() {
            let rows = budget.page(256);
            let count = self
                .reactor
                .check_part(&mut place, rows, &mut found)
                .await?;
            for _ in 0..count {
                budget.item();
            }
            budget.rows(count);
            if enough(budget, began) {
                break;
            }
        }
        found.shorten(self.most);
        work.documents = found.documents as u64;
        work.report = json!({"check": found});
        if !place.is_done() {
            work.place = json!(place);
            return Ok(Step::NOW);
        }
        work.report["server"] = self.facts.read().await?;
        Ok(Step::Done)
    }
}

/// What `ph-rs doctor` prints about a server beside the check.
#[derive(Clone)]
pub struct Facts {
    reactor: Reactor,
    sync: SyncManager,
    key: String,
    address: String,
    drives: Value,
    #[cfg(feature = "native")]
    config: ph_runtime::Config,
}
impl Facts {
    pub fn of(runtime: &Runtime, sync: SyncManager) -> Self {
        Self {
            reactor: runtime.reactor().clone(),
            sync,
            key: runtime.key.did().into(),
            address: runtime.account.address.clone(),
            drives: json!(runtime.drives),
            #[cfg(feature = "native")]
            config: runtime.config.clone(),
        }
    }
    async fn read(&self) -> Result<Value> {
        let reactor = &self.reactor;
        let replay = reactor.config().replay;
        let channels = self.sync.states().await?;
        let held: usize = channels.iter().map(|channel| channel.holds.len()).sum();
        #[allow(unused_mut)]
        let mut facts = json!({
            "head": reactor.store().head().await?,
            "key": self.key,
            "address": self.address,
            "models": reactor.registry().iter().count(),
            "channels": channels.len(),
            "held": held,
            "drives": self.drives,
            "replayFingerprint": replay.fingerprint(),
            "featureFlags": ph_sdk::FeatureFlags::from(replay),
        });
        #[cfg(feature = "native")]
        if let Some(schema) = self.config.schema().await? {
            facts["schemaVersion"] = json!(schema.version);
            facts["pendingMigrations"] = json!(schema.pending);
        }
        Ok(facts)
    }
}

/// Makes the store smaller.
pub struct Compact {
    pub reactor: Reactor,
    /// People work with the store at the same time.
    pub online: bool,
}
impl Compact {
    /// How long the database may give free space back in one step, and the pause
    /// after it. Nobody can write during such a step.
    fn slice(&self) -> (Duration, Duration) {
        match self.online {
            // PostgreSQL does nothing with less.
            true => (Duration::from_millis(500), Duration::from_millis(500)),
            false => (Duration::from_secs(10), Duration::ZERO),
        }
    }
}
#[derive(Default, Serialize, Deserialize)]
#[serde(default)]
struct Shrinking {
    records: Compacting,
    busy: u32,
}
#[async_trait]
impl Kind for Compact {
    fn name(&self) -> &'static str {
        "compact"
    }
    async fn step(&self, work: &mut Work, budget: &Budget) -> Result<Step> {
        let began = ph_rt::time::Instant::now();
        let mut place: Shrinking = read(&work.place)?;
        if !place.records.is_done() {
            let mut total: Compaction = read(&work.report)?;
            while !place.records.is_done() {
                let rows = budget.page(256);
                let stop = || budget.stop().is_cancelled();
                let seen = self
                    .reactor
                    .compact_page(&mut place.records, rows, &mut total, stop)
                    .await?;
                work.documents += seen as u64;
                budget.item();
                budget.rows(rows as usize);
                if enough(budget, began) {
                    break;
                }
            }
            work.report = json!(total);
            work.place = json!(place);
            return Ok(Step::NOW);
        }
        // The database gives free space back in steps of limited length.
        let (slice, pause) = self.slice();
        let millis = u64::try_from(slice.as_millis())?;
        match self.reactor.store().reclaim(millis).await? {
            Reclaim::Busy if place.busy < 5 => {
                place.busy += 1;
                work.place = json!(place);
                return Ok(Step::More(Duration::from_secs(1)));
            }
            Reclaim::Busy => {
                work.report["message"] = json!(
                    "The database was busy, so its files may still hold free space. Run the command again."
                );
            }
            Reclaim::Unsupported(reason) => work.report["message"] = json!(reason),
            Reclaim::Done {
                before,
                after,
                more,
                ..
            } => {
                let first = work.report["bytes"]["before"].as_u64().unwrap_or(before);
                work.report["bytes"] = json!({"before": first, "after": after});
                if more && after < before {
                    return Ok(Step::More(pause));
                }
            }
        }
        Ok(Step::Done)
    }
}

/// Calculates the documents again from their operations.
pub struct Rebuild {
    pub reactor: Reactor,
}
#[async_trait]
impl Kind for Rebuild {
    fn name(&self) -> &'static str {
        "rebuild"
    }
    async fn step(&self, work: &mut Work, budget: &Budget) -> Result<Step> {
        let began = ph_rt::time::Instant::now();
        let mut place: Rebuilding = read(&work.place)?;
        let mut total = work.report["rebuilt"].as_u64().unwrap_or(0);
        while !place.is_done() {
            // A document can be large, and a page is in the memory as a whole.
            let documents = u32::try_from(budget.batch(8)).context("a page")?;
            let page = self.reactor.rebuild_page(&mut place, documents).await?;
            total += page.rebuilt as u64;
            for _ in 0..page.rebuilt {
                budget.item();
            }
            budget.rows(page.seen);
            if enough(budget, began) {
                break;
            }
        }
        work.report = json!({"rebuilt": total});
        work.documents = total;
        work.place = json!(place);
        Ok(if place.is_done() {
            Step::Done
        } else {
            Step::NOW
        })
    }
}

/// Encrypts the vault with another master key.
pub struct VaultRotation {
    pub vault: Option<Vault>,
}
impl VaultRotation {
    /// A part of the server that encrypted a value before the change has stored
    /// it after this time.
    const PAUSE: Duration = Duration::from_secs(30);
}
#[async_trait]
impl Kind for VaultRotation {
    fn name(&self) -> &'static str {
        "vault-rotation"
    }
    async fn step(&self, work: &mut Work, _: &Budget) -> Result<Step> {
        let vault = self.vault.as_ref();
        let vault = vault.context("this server has no encrypted values, because it runs no workflows and no AI gateway")?;
        let changed: bool = read(&work.place)?;
        if !changed {
            work.report = json!(vault.begin_rotation().await?);
            work.place = json!(true);
            return Ok(Step::More(Self::PAUSE));
        }
        let late = vault.end_rotation().await?;
        let values = work.report["values"].as_u64().unwrap_or(0);
        work.report["values"] = json!(values + late as u64);
        Ok(Step::Done)
    }
}
