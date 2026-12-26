//! All integration tests of this crate in one program, which links once.

mod authorization;
mod common;
mod identity;
mod keystore;
mod offline;
#[path = "../../ph-runtime/tests/common/outage.rs"]
mod outage;
mod private;
mod renown;
mod stored;
