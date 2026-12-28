//! All integration tests of this crate in one program, which links once.

mod checks;
mod closing;
#[cfg(not(windows))]
mod companion;
mod delivery;
mod factories;
mod host;
mod isolates;
mod listeners;
#[cfg(not(windows))]
mod models;
#[path = "../../ph-runtime/tests/common/outage.rs"]
mod outage;
mod packages;
mod processors;
mod resolvers;
mod scalars;
mod sharing;
mod supervisor;
mod support;
#[path = "../../ph-store/tests/common/watched.rs"]
mod watched;
