//! What the operator allows the code of a model package to use.
use ph_model::{ModelError, Result};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, fmt::Display, ops::RangeInclusive, time::Duration};

/// WebAssembly counts instructions instead of time, so that a model has the
/// same limit on every machine.
const FUEL_PER_SECOND: u64 = 100_000_000;

/// The limits of all model packages, and other ones for a package by name. An
/// absent value has the default of the host that runs the package.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
pub struct ModelLimits {
    /// One call of a reducer, a validator or an upgrade.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub call_seconds: Option<u64>,
    /// The heap of the model in MiB.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub worker_memory_mb: Option<u32>,
    /// One message between the server and the model, in each direction. It
    /// holds the state of the document.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_message_bytes: Option<usize>,
    /// Other limits by package name.
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub packages: BTreeMap<String, PackageLimits>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
pub struct PackageLimits {
    /// As `callSeconds` above, for this package.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub call_seconds: Option<u64>,
    /// As `workerMemoryMb` above, for this package.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub worker_memory_mb: Option<u32>,
    /// As `maxMessageBytes` above, for this package.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_message_bytes: Option<usize>,
}

impl PackageLimits {
    fn validate(&self, setting: &str) -> Result<()> {
        within(setting, "callSeconds", self.call_seconds, 1..=3600)?;
        within(
            setting,
            "workerMemoryMb",
            self.worker_memory_mb,
            128..=65_536,
        )?;
        let bytes = 1 << 20..=256 << 20;
        within(setting, "maxMessageBytes", self.max_message_bytes, bytes)
    }
    fn memory_bytes(&self) -> Option<usize> {
        Some((self.worker_memory_mb? as usize).saturating_mul(1 << 20))
    }
    pub(crate) fn node(&self, options: &mut ph_model_js::NodeOptions) {
        set(
            &mut options.timeout,
            self.call_seconds.map(Duration::from_secs),
        );
        set(&mut options.heap_mb, self.worker_memory_mb);
        set(&mut options.max_frame_bytes, self.max_message_bytes);
    }
    #[cfg(feature = "quickjs")]
    pub(crate) fn quickjs(&self, options: &mut ph_model_js::QuickJsOptions) {
        set(
            &mut options.timeout,
            self.call_seconds.map(Duration::from_secs),
        );
        set(&mut options.max_heap_bytes, self.memory_bytes());
        set(&mut options.max_frame_bytes, self.max_message_bytes);
    }
    pub(crate) fn wasm(&self, options: &mut ph_model_wasm::WasmOptions) {
        let fuel = self.call_seconds.map(|n| n.saturating_mul(FUEL_PER_SECOND));
        set(&mut options.fuel, fuel);
        set(&mut options.max_memory_bytes, self.memory_bytes());
        set(&mut options.max_frame_bytes, self.max_message_bytes);
    }
}

fn set<T>(field: &mut T, value: Option<T>) {
    if let Some(value) = value {
        *field = value;
    }
}

fn within<T: PartialOrd + Display>(
    setting: &str,
    name: &str,
    value: Option<T>,
    range: RangeInclusive<T>,
) -> Result<()> {
    match value {
        Some(value) if !range.contains(&value) => Err(ModelError::Invalid(format!(
            "{setting}.{name} is {value}, but it must be between {} and {}",
            range.start(),
            range.end()
        ))),
        _ => Ok(()),
    }
}

impl ModelLimits {
    /// Check the values of the setting with this name.
    pub fn validate(&self, setting: &str) -> Result<()> {
        self.general().validate(setting)?;
        for (name, limits) in &self.packages {
            limits.validate(&format!("{setting}.packages.{name}"))?;
        }
        Ok(())
    }
    fn general(&self) -> PackageLimits {
        PackageLimits {
            call_seconds: self.call_seconds,
            worker_memory_mb: self.worker_memory_mb,
            max_message_bytes: self.max_message_bytes,
        }
    }
    /// The limits of one package.
    pub fn of(&self, package: &str) -> PackageLimits {
        let general = self.general();
        let own = self.packages.get(package).copied().unwrap_or_default();
        PackageLimits {
            call_seconds: own.call_seconds.or(general.call_seconds),
            worker_memory_mb: own.worker_memory_mb.or(general.worker_memory_mb),
            max_message_bytes: own.max_message_bytes.or(general.max_message_bytes),
        }
    }
}
