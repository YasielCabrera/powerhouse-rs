//! What a TypeScript processor factory needs from its host. A factory makes
//! one set of processors per drive, and each of them gets the operations of the
//! whole server that its filter selects. Rust keeps their filters, positions
//! and failures, and asks the guest only to run a handler.
use crate::{Result, Value, air::PLACES, json};
use anyhow::ensure;
use ph_drive::DRIVE;
use ph_rt::async_trait;
use std::{collections::BTreeSet, time::Duration};

/// The handlers of one factory. A handler that throws is an answer,
/// `{"error": message}`. With `"conflict": true` it is a [`TablesConflict`],
/// and not the fault of the handler. An `Err` means that the host cannot run it
/// now: the record is not parked, and the delivery is tried again.
///
/// A processor has one call at a time, but several processors of the factory
/// can have theirs at the same time. `object` in the description of a processor
/// is the name of its object, and a delivery has the same name. If the object
/// still works, `busy` is the name in the delivery that it works for.
#[async_trait]
pub trait FactoryHost: Send + Sync {
    fn factory(&self) -> &DriveFactory;
    /// The `host` that a processor module sees: key, address, requiresPerson.
    fn describe(&self) -> Result<Value>;
    /// The longest time that a handler may take for one operation.
    fn timeout(&self) -> Duration {
        Duration::MAX
    }
    /// The largest batch that the guest can receive.
    fn batch_bytes(&self) -> usize {
        usize::MAX
    }
    /// The identity of the code, if the guest costs something while it runs. A
    /// server that starts again with the same code then makes the processors of
    /// the drives when there is something for them, and not at once. The guest
    /// can also end between two calls and forget its processors.
    fn on_demand(&self) -> Option<String> {
        None
    }
    /// Whether the guest keeps the position of a processor in the same database
    /// as its rows. Then each delivery has a `position`. With `check`, an earlier
    /// delivery may have arrived without an answer, so the guest compares first.
    fn positions(&self) -> bool {
        false
    }
    /// Fails while the guest cannot run at all, which is not the fault of a
    /// handler.
    async fn ready(&self) -> Result<()> {
        Ok(())
    }
    /// How many processors can work at the same time.
    fn places(&self) -> usize {
        PLACES
    }
    /// Whether the guest still answers while a call is over its limit, and no
    /// other call can be the one that it waited for. If not, the call gets a
    /// second try without the others.
    async fn answers(&self) -> bool {
        true
    }
    async fn request(&self, payload: Value, limit: Duration) -> Result<Value>;
}

/// The handler broke the guest instead of throwing. That parks its record.
#[derive(Debug)]
pub struct HandlerFailed(pub String);
impl std::fmt::Display for HandlerFailed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for HandlerFailed {}

/// The guest ended during a call. Each call that it had can be the reason, so
/// this one runs again without the others. If the guest then ends again, that
/// parks its record.
#[derive(Debug)]
pub struct GuestEnded(pub String);
impl std::fmt::Display for GuestEnded {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for GuestEnded {}

/// Another transaction was in the way of the one that has the rows of a
/// delivery. The database took all of it back, and usually takes it when it
/// comes again.
#[derive(Debug)]
pub struct TablesConflict(pub String);
impl std::fmt::Display for TablesConflict {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "another transaction was in the way: {}", self.0)
    }
}
impl std::error::Error for TablesConflict {}

pub struct DriveFactory {
    pub(crate) types: BTreeSet<String>,
    pub(crate) opened: u64,
    pub(crate) app: String,
}
impl DriveFactory {
    pub fn new(options: &Value) -> Result<Self> {
        let types = options
            .get("driveTypes")
            .map(|v| serde_json::from_value(v.clone()))
            .transpose()?
            .unwrap_or_else(|| {
                BTreeSet::from([
                    DRIVE.to_owned(),
                    ph_sdk::system_models::document_drive::ID.to_owned(),
                ])
            });
        let app = options["processorApp"].as_str().unwrap_or("switchboard");
        ensure!(
            matches!(app, "connect" | "switchboard") && !types.is_empty(),
            "invalid processor host"
        );
        Ok(Self {
            types,
            opened: 0,
            app: app.into(),
        })
    }
    pub fn installed_at(&mut self, ordinal: u64) {
        self.opened = ordinal;
    }
    pub fn initial(&self) -> Value {
        json!({"installedAt":self.opened})
    }
}
