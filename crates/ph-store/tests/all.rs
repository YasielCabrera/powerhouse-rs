//! All integration tests of this crate in one program, which links once.

mod archive;
mod common;
mod embedded;
#[path = "common/host.rs"]
mod host;
mod memory;
mod segments;
#[path = "common/watched.rs"]
mod watched;
