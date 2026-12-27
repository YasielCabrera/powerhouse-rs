//! Opt-in, per-instance OpenTelemetry for Reactor, Switchboard and native apps.
//! No process-global providers. A trace contains operation classes, timings
//! and counts. Document identifiers, actors, jobs and payloads never leave it.
#[cfg(feature = "native")]
mod errors;
#[cfg(feature = "json")]
pub mod json;
#[cfg(feature = "record")]
mod metrics;
mod options;
#[cfg(feature = "native")]
mod provider;
#[cfg(feature = "record")]
mod record;
#[cfg(feature = "record")]
mod report;
#[cfg(feature = "record")]
mod server;
#[cfg(feature = "native")]
mod telemetry;
#[cfg(feature = "native")]
pub use errors::Reporter;
pub use options::{ErrorReports, Options};
#[cfg(feature = "record")]
pub use record::Record;
#[cfg(feature = "native")]
pub use telemetry::Telemetry;
