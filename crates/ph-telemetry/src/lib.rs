//! Opt-in, per-instance OpenTelemetry for Reactor, Switchboard and native apps.
//! No process-global providers. A trace contains operation classes, timings
//! and counts. Document identifiers, actors, jobs and payloads never leave it.
#[cfg(feature = "native")]
mod errors;
#[cfg(feature = "native")]
mod metrics;
mod options;
#[cfg(feature = "native")]
mod provider;
#[cfg(feature = "native")]
mod telemetry;
#[cfg(feature = "native")]
pub use errors::Reporter;
pub use options::{ErrorReports, Options};
#[cfg(feature = "native")]
pub use telemetry::Telemetry;
