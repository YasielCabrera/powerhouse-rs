//! Fleet-wide options. Authority belongs to the operator, never to a sync
//! message, a co-resident package or an untrusted document.
use crate::{
    Boxed, QUEUE, Reactor, ReplayOptions, State, Store,
    links::{RECORDS, VERSION},
};
use anyhow::{Context, Result, ensure};
use ph_store::Commit;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::sync::atomic::Ordering;

pub(crate) const SETTINGS: &str = "reactor.settings";
const PROFILE: &str = "replay";

/// Wire keys used by host-core and Connect. Keep omissions until environment
/// conflicts have been checked. An explicit featureFlags object (even an empty
/// object) uses the TypeScript defaults.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
pub struct FeatureFlags {
    /// Decide about each operation from the rules in its document.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub document_decisions: Option<bool>,
    /// Refuse operations that the permissions of a document do not allow.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub auth_enforcement: Option<bool>,
    /// Use group documents in permissions.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub auth_groups: Option<bool>,
    /// Use conditions in permissions.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub auth_conditions: Option<bool>,
    /// The undo of base reducer 3. Only `true` is supported.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub undo_v3: Option<bool>,
}

impl From<ReplayOptions> for FeatureFlags {
    fn from(opts: ReplayOptions) -> Self {
        Self {
            document_decisions: Some(opts.document_decisions),
            auth_enforcement: Some(opts.auth_enforcement),
            auth_groups: Some(opts.auth_groups),
            auth_conditions: Some(opts.auth_conditions),
            undo_v3: Some(true),
        }
    }
}

impl FeatureFlags {
    pub fn resolve(self) -> Result<ReplayOptions> {
        ensure!(
            self.undo_v3 != Some(false),
            "This port requires undoV3 and base-reducer 3"
        );
        let options = ReplayOptions {
            document_decisions: self.document_decisions.unwrap_or(false),
            auth_enforcement: self.auth_enforcement.unwrap_or(false),
            auth_groups: self.auth_groups.unwrap_or(false),
            auth_conditions: self.auth_conditions.unwrap_or(false),
        };
        options.check()?;
        Ok(options)
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
pub struct Protocol {
    /// Without this object the first four flags are on. In an object, a missing
    /// flag is off.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub feature_flags: Option<FeatureFlags>,
    /// The signature that a new document needs. Only `v2-required` is
    /// supported.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub create_signature_policy: Option<String>,
    /// What to do with stored documents of an older protocol. Only `refuse` is
    /// supported.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub unsupported_stored_documents: Option<String>,
}
impl Protocol {
    pub fn resolve(&self) -> Result<ReplayOptions> {
        ensure!(
            matches!(
                self.create_signature_policy.as_deref(),
                None | Some("v2-required")
            ),
            "createSignaturePolicy must be \"v2-required\". This port does not support \"legacy\""
        );
        ensure!(
            matches!(
                self.unsupported_stored_documents.as_deref(),
                None | Some("refuse")
            ),
            "unsupportedStoredDocuments must be \"refuse\". This port does not support \"read-only\""
        );
        Ok(self
            .feature_flags
            .map(FeatureFlags::resolve)
            .transpose()?
            .unwrap_or_default())
    }

    pub fn with_environment(&self, read: impl Fn(&str) -> Option<String>) -> Result<Self> {
        let mut next = self.clone();
        let mut flags = self.feature_flags.unwrap_or_default();
        for (name, slot) in [
            ("REACTOR_DOCUMENT_DECISIONS", &mut flags.document_decisions),
            ("REACTOR_AUTH_ENFORCEMENT", &mut flags.auth_enforcement),
            ("REACTOR_AUTH_GROUPS", &mut flags.auth_groups),
            ("REACTOR_AUTH_CONDITIONS", &mut flags.auth_conditions),
            ("REACTOR_UNDO_V3", &mut flags.undo_v3),
        ] {
            if let Some(raw) = read(name) {
                let value: bool = raw
                    .parse()
                    .with_context(|| format!("{name} must be true or false"))?;
                ensure!(
                    slot.is_none_or(|old| old == value),
                    "reactor.protocol conflict for {name}"
                );
                *slot = Some(value);
            }
        }
        if flags != FeatureFlags::default() {
            next.feature_flags = Some(flags);
        }
        for (name, slot) in [
            ("CREATE_SIGNATURE_POLICY", &mut next.create_signature_policy),
            (
                "REACTOR_UNSUPPORTED_STORED_DOCUMENTS",
                &mut next.unsupported_stored_documents,
            ),
        ] {
            if let Some(value) = read(name) {
                ensure!(
                    slot.as_ref().is_none_or(|old| *old == value),
                    "reactor.protocol conflict for {name}"
                );
                *slot = Some(value);
            }
        }
        next.resolve()?;
        Ok(next)
    }
}

async fn pinned(store: &dyn Store, options: ReplayOptions) -> Result<bool> {
    let stored = store.get(SETTINGS, PROFILE).await?;
    if let Some(profile) = stored.value {
        ensure!(
            profile == json!(options),
            "ReplayProfileMismatch: durable profile {profile} differs from requested {}",
            json!(options)
        );
        return Ok(true);
    }
    ensure!(
        stored.revision == 0,
        "ReplayProfileMissing: replay settings were removed"
    );
    // Stores written before this guard used full enforcement. An empty
    // namespace can choose a different fleet, including a TS default profile.
    if options != ReplayOptions::default()
        && (store.head().await? > 0 || !store.scan(QUEUE, "", None, 1).await?.is_empty())
    {
        // A concurrent first enqueue can have won since get().
        ensure!(
            store.get(SETTINGS, PROFILE).await?.value == Some(json!(options)),
            "ReplayProfileMismatch: cannot change the replay profile of an unpinned database with existing history"
        );
        return Ok(true);
    }
    Ok(false)
}

impl Reactor {
    /// Validate persisted consensus settings before recovery or any public
    /// read, and convert the records of an earlier version. Cache only an
    /// observed, immutable pin.
    pub async fn verify_profile(&self) -> Result<()> {
        // Every read asks this, and nearly none has to look into the store.
        let converted = || self.0.records_checked.load(Ordering::Acquire);
        if self.0.profile_checked.load(Ordering::Acquire)
            && (self.2 == State::Converting || converted())
        {
            return Ok(());
        }
        self.check_store().await
    }
    fn check_store(&self) -> Boxed<'_, ()> {
        Box::pin(self.check_settings())
    }
    async fn check_settings(&self) -> Result<()> {
        if !self.0.profile_checked.load(Ordering::Acquire)
            && pinned(self.store().as_ref(), self.config().replay).await?
        {
            self.0.profile_checked.store(true, Ordering::Release);
        }
        if self.2 == State::Converting {
            return Ok(());
        }
        self.upgrade_records().await
    }

    /// The first admission and its immutable replay profile either commit
    /// together or both retry. This also covers a crash with no committed rows.
    pub(crate) async fn stage_profile(&self, batch: &mut Commit) -> Result<()> {
        self.verify_profile().await?;
        if !self.0.profile_checked.load(Ordering::Acquire) {
            batch
                .guard(SETTINGS, PROFILE, 0)
                .put(SETTINGS, PROFILE, json!(self.config().replay));
        }
        if !self.0.records_checked.load(Ordering::Acquire) {
            batch
                .guard(SETTINGS, RECORDS, 0)
                .put(SETTINGS, RECORDS, json!(VERSION));
        }
        Ok(())
    }
}
