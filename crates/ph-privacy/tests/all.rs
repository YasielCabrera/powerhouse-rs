//! All integration tests of this crate in one program, which links once.

mod failures;
mod service;
#[path = "../../ph-store/tests/common/watched.rs"]
mod watched;
