//! All integration tests of this crate in one program, which links once.

mod assemble;
mod clear;
mod drives;
#[cfg(feature = "postgres")]
mod fleet;
mod identity;
#[path = "../../ph-reactor/tests/idle/mod.rs"]
mod idle;
mod limits;
mod login;
#[path = "common/outage.rs"]
mod outage;
mod outages;
#[cfg(feature = "postgres")]
#[path = "../../ph-store-pg/tests/support/pooler.rs"]
mod pooler;
#[path = "common/records.rs"]
mod records;
mod recovery;
mod startup;
#[cfg(feature = "postgres")]
#[allow(dead_code, reason = "the other tests use the rest")]
#[path = "../../ph-store-pg/tests/support/mod.rs"]
mod support;
#[path = "../../ph-store/tests/common/watched.rs"]
mod watched;
