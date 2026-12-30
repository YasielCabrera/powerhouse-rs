//! All integration tests of this crate in one program, which links once.

mod answers;
mod failures;
mod folder;
mod index;
mod limits;
#[path = "../../ph-workflow/tests/support/log.rs"]
mod log;
mod memory;
mod orders;
mod passes;
mod reservations;
mod store;
mod transfer;
#[path = "../../ph-store/tests/common/watched.rs"]
mod watched;
