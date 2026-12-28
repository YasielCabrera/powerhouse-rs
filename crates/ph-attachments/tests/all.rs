//! All integration tests of this crate in one program, which links once.

mod answers;
mod folder;
mod index;
mod limits;
mod orders;
mod passes;
mod reservations;
mod store;
mod transfer;
#[path = "../../ph-store/tests/common/watched.rs"]
mod watched;
