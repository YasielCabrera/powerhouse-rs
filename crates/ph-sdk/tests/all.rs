//! All integration tests of this crate in one program, which links once.

mod apps;
mod archives;
mod changes;
#[path = "../../ph-store/tests/common/closed.rs"]
mod closed;
mod deletion;
mod directories;
mod drafts;
#[path = "../../ph-reactor/tests/idle/mod.rs"]
mod idle;
mod models;
mod sharing;
mod upgrades;
#[path = "../../ph-store/tests/common/watched.rs"]
mod watched;
