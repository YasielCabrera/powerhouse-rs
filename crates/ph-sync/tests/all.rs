//! All integration tests of this crate in one program, which links once.

mod behind;
#[path = "../../ph-store/tests/common/closed.rs"]
mod closed;
mod damaged;
mod erasures;
mod filling;
mod first;
mod follow;
mod idle;
mod intake;
mod late;
mod local;
mod log;
mod outside;
mod owners;
mod parts;
mod passes;
mod peers;
mod purge;
mod quarantine;
mod records;
mod replaced;
mod since;
mod status;
mod together;
mod unconfirmed;
mod upgrades;
mod waiting;
#[path = "../../ph-store/tests/common/watched.rs"]
mod watched;
